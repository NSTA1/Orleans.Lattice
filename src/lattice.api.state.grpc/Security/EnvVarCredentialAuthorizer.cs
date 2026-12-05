using System.Collections.Concurrent;
using System.Text;
using Grpc.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Orleans.Lattice.Api.State.Grpc;

/// <summary>
/// A turnkey reference <see cref="ILatticeStateApiAuthorizer"/> that validates the
/// inbound <c>authorization: Basic base64(user:pass)</c> header against an
/// environment-variable-backed credential dictionary of salted PBKDF2-SHA256
/// password hashes (never plaintext), replacing the default
/// <see cref="DenyAllStateApiAuthorizer"/>.
/// </summary>
/// <remarks>
/// <para>
/// Each credential lives in an environment variable named
/// <c>&lt;prefix&gt;&lt;username&gt;</c> (the prefix defaults to
/// <c>LATTICE_STATE_USER_</c>) whose value is an encoded
/// <c>pbkdf2-sha256$&lt;iterations&gt;$&lt;salt&gt;$&lt;key&gt;</c> hash produced by
/// the credential-generation helper <c>tools/New-LatticeStateCredential.ps1</c>. The authorizer
/// re-derives the presented password with the embedded salt and iteration count
/// and compares in constant time via <see cref="LatticePasswordHash.Verify"/>.
/// </para>
/// <para>
/// Because username/password credentials are low-entropy and guessable, the
/// authorizer applies a per-username failed-attempt lockout
/// (<see cref="EnvVarCredentialAuthorizerOptions.MaxFailedAttempts"/> /
/// <see cref="EnvVarCredentialAuthorizerOptions.LockoutDuration"/>) to blunt
/// brute-force attempts. Authorization is flat: the call's
/// <see cref="LatticeStateApiOperation"/> and target tree are not consulted (the
/// seam keeps them available for future role / per-tree scoping).
/// </para>
/// </remarks>
public sealed class EnvVarCredentialAuthorizer : ILatticeStateApiAuthorizer
{
    private const string AuthorizationHeaderName = "authorization";
    private const string BasicScheme = "Basic ";

    // A well-formed dummy hash used to equalise the verification cost for an
    // unknown username, so a caller cannot distinguish "no such user" from
    // "wrong password" by timing the response.
    private static readonly string DummyHash =
        LatticePasswordHash.Hash("not-a-real-password-placeholder", LatticePasswordHash.DefaultIterations);

    private readonly IEnvironmentVariableReader _environment;
    private readonly IOptionsMonitor<EnvVarCredentialAuthorizerOptions> _options;
    private readonly ILogger<EnvVarCredentialAuthorizer> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly ConcurrentDictionary<string, AttemptRecord> _attempts;
    private int _verificationCount;

    /// <summary>
    /// The comparer the failed-attempt map is keyed by. It must share the identity
    /// semantics of the credential lookup it guards: process environment variables
    /// are case-insensitive on Windows, so <c>alice</c> and <c>ALICE</c> resolve to
    /// the same credential there and must therefore share one lockout record.
    /// Keying ordinally on that platform gave every case variant its own budget,
    /// which both multiplied the lockout allowance and let a caller grow the
    /// attempt map without bound from a single known username.
    /// </summary>
    private static StringComparer PlatformUsernameComparer =>
        OperatingSystem.IsWindows() ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal;

    /// <summary>
    /// The number of distinct usernames currently tracked in the failed-attempt
    /// map. Exposed for unit testing that unknown-user probes never populate it.
    /// </summary>
    internal int TrackedUsernameCount => _attempts.Count;

    /// <summary>
    /// The number of PBKDF2 password verifications the authorizer has performed.
    /// Exposed for unit testing that every terminal outcome - including the
    /// lockout and unknown-user branches - spends one verification, so response
    /// timing does not leak user-existence or lockout state.
    /// </summary>
    internal int VerificationCount => Volatile.Read(ref _verificationCount);

    private bool SpendVerification(string password, string encodedHash)
    {
        Interlocked.Increment(ref _verificationCount);
        return LatticePasswordHash.Verify(password, encodedHash);
    }

    /// <summary>Initialises the authorizer.</summary>
    /// <param name="environment">The environment-variable source.</param>
    /// <param name="options">The lockout and prefix options.</param>
    /// <param name="logger">The logger.</param>
    /// <param name="timeProvider">The time source driving the lockout window.</param>
    public EnvVarCredentialAuthorizer(
        IEnvironmentVariableReader environment,
        IOptionsMonitor<EnvVarCredentialAuthorizerOptions> options,
        ILogger<EnvVarCredentialAuthorizer> logger,
        TimeProvider? timeProvider = null)
        : this(environment, options, logger, timeProvider, PlatformUsernameComparer)
    {
    }

    /// <summary>
    /// Initialises the authorizer with an explicit username comparer. Exposed so a
    /// test can exercise the case-insensitive (Windows) credential-lookup shape on
    /// any host platform, rather than leaving that branch untested off Windows.
    /// </summary>
    /// <param name="environment">The environment-variable source.</param>
    /// <param name="options">The lockout and prefix options.</param>
    /// <param name="logger">The logger.</param>
    /// <param name="timeProvider">The time source driving the lockout window.</param>
    /// <param name="usernameComparer">The comparer keying the failed-attempt map.</param>
    internal EnvVarCredentialAuthorizer(
        IEnvironmentVariableReader environment,
        IOptionsMonitor<EnvVarCredentialAuthorizerOptions> options,
        ILogger<EnvVarCredentialAuthorizer> logger,
        TimeProvider? timeProvider,
        StringComparer usernameComparer)
    {
        ArgumentNullException.ThrowIfNull(environment);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(usernameComparer);

        _environment = environment;
        _options = options;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _attempts = new ConcurrentDictionary<string, AttemptRecord>(usernameComparer);
    }

    /// <inheritdoc />
    public Task<bool> IsAuthorizedAsync(LatticeStateApiAuthorizationContext authorizationContext, CancellationToken cancellationToken)
    {
        var header = authorizationContext.Call.RequestHeaders.GetValue(AuthorizationHeaderName);
        return Task.FromResult(Authorize(header));
    }

    /// <summary>
    /// Validates an <c>authorization</c> header value (for example
    /// <c>Basic dXNlcjpwYXNz</c>) against the credential dictionary. Exposed for
    /// unit testing without constructing a gRPC <see cref="ServerCallContext"/>.
    /// </summary>
    /// <param name="authorizationHeader">The raw header value, or <see langword="null"/> when absent.</param>
    /// <returns><see langword="true"/> when the credential is valid and the username is not locked out.</returns>
    internal bool Authorize(string? authorizationHeader)
    {
        if (!TryDecodeBasic(authorizationHeader, out var username, out var password))
        {
            _logger.LogWarning("Api.State: rejected call - missing or malformed Basic authorization header.");
            return false;
        }

        if (!IsValidUsername(username))
        {
            _logger.LogWarning("Api.State: rejected call - username is not a valid environment-variable name.");
            return false;
        }

        var options = _options.CurrentValue;
        var encodedHash = _environment.GetVariable(options.EnvironmentVariablePrefix + username);

        if (encodedHash is null)
        {
            // Unknown user: spend the same verification cost against a dummy hash
            // so response timing does not reveal whether the user exists, but do
            // NOT create a per-username attempt record. Tracking unknown users
            // would let a remote caller grow the attempt map without bound by
            // presenting an unlimited stream of distinct usernames (CWE-770).
            _ = SpendVerification(password, DummyHash);
            return false;
        }

        // Only real credentials populate the map, and the comparer matches the
        // credential lookup's own identity semantics, so case variants of one
        // credential share a single record. The working set is therefore bounded
        // by the number of configured users.
        var record = _attempts.GetOrAdd(username, static _ => new AttemptRecord());

        lock (record.Gate)
        {
            var now = _timeProvider.GetUtcNow();
            if (record.LockedUntil is { } lockedUntil && now < lockedUntil)
            {
                // Spend an equivalent dummy verification before returning so the
                // lockout branch's response latency matches the verify-bearing
                // branches. Without it, a locked-out real account replies faster
                // (no PBKDF2), leaking user-existence and lockout state by timing.
                _ = SpendVerification(password, DummyHash);
                _logger.LogWarning(
                    "Api.State: rejected call - user is temporarily locked out after repeated failures.");
                return false;
            }

            var verified = SpendVerification(password, encodedHash);

            if (verified)
            {
                record.Failures = 0;
                record.LockedUntil = null;
                return true;
            }

            record.Failures++;
            if (record.Failures >= options.MaxFailedAttempts)
            {
                // Saturate rather than overflow: a "lock for good" duration such as
                // TimeSpan.MaxValue would otherwise throw here and leave the lockout
                // unapplied, re-opening the credential to unlimited guessing.
                var lockout = EffectiveLockoutDuration(options.LockoutDuration);
                record.LockedUntil = lockout >= DateTimeOffset.MaxValue - now
                    ? DateTimeOffset.MaxValue
                    : now + lockout;
                record.Failures = 0;
                _logger.LogWarning(
                    "Api.State: user locked out for {LockoutSeconds}s after {MaxFailedAttempts} consecutive failures.",
                    lockout.TotalSeconds,
                    options.MaxFailedAttempts);
            }

            return false;
        }
    }

    /// <summary>
    /// Resolves the lockout window actually applied. A negative duration would
    /// date the lock in the past (or, at <see cref="TimeSpan.MinValue"/>, throw
    /// before the lock is recorded), silently disabling brute-force protection,
    /// so it fails closed to the default window instead.
    /// </summary>
    internal static TimeSpan EffectiveLockoutDuration(TimeSpan configured) =>
        configured < TimeSpan.Zero ? DefaultLockoutDuration : configured;

    /// <summary>The lockout window applied when the configured one is negative.</summary>
    internal static readonly TimeSpan DefaultLockoutDuration = TimeSpan.FromMinutes(1);

    private static bool TryDecodeBasic(string? header, out string username, out string password)
    {
        username = string.Empty;
        password = string.Empty;

        if (string.IsNullOrWhiteSpace(header) ||
            !header.StartsWith(BasicScheme, StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        var encoded = header[BasicScheme.Length..].Trim();
        string decoded;
        try
        {
            decoded = Encoding.UTF8.GetString(Convert.FromBase64String(encoded));
        }
        catch (FormatException)
        {
            return false;
        }

        var separator = decoded.IndexOf(':', StringComparison.Ordinal);
        if (separator < 0)
        {
            return false;
        }

        username = decoded[..separator];
        password = decoded[(separator + 1)..];
        return username.Length > 0;
    }

    private static bool IsValidUsername(string username)
    {
        if (username.Length == 0)
        {
            return false;
        }

        var first = username[0];
        if (!char.IsAsciiLetter(first) && first != '_')
        {
            return false;
        }

        foreach (var c in username)
        {
            if (!char.IsAsciiLetterOrDigit(c) && c != '_')
            {
                return false;
            }
        }

        return true;
    }

    private sealed class AttemptRecord
    {
        public object Gate { get; } = new();

        public int Failures { get; set; }

        public DateTimeOffset? LockedUntil { get; set; }
    }
}
