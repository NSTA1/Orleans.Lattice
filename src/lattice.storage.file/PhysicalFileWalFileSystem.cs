using System.Runtime.InteropServices;

namespace Orleans.Lattice.Storage.File;

/// <summary>
/// The production <see cref="IFileWalFileSystem"/>: opens real
/// <see cref="FileStream"/> instances and replaces the segment file with an
/// overwriting move. Stateless, so a single instance serves every shard.
/// </summary>
internal sealed class PhysicalFileWalFileSystem : IFileWalFileSystem
{
    /// <summary>The shared instance.</summary>
    public static readonly PhysicalFileWalFileSystem Instance = new();

    private PhysicalFileWalFileSystem()
    {
    }

    /// <inheritdoc />
    public FileStream OpenLog(string path) =>
        new(path, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);

    /// <inheritdoc />
    public FileStream CreateCompactionTarget(string path) =>
        new(path, FileMode.Create, FileAccess.Write, FileShare.None);

    /// <inheritdoc />
    public void ReplaceLog(string compactedPath, string logPath) =>
        System.IO.File.Move(compactedPath, logPath, overwrite: true);

    /// <inheritdoc />
    /// <remarks>
    /// Creates a hard link on Windows, where freeing a replaced file inside the
    /// move costs about 0.2 ms per MiB on NTFS (issue #6905). .NET has no
    /// portable hard-link API, so other platforms, and any volume that refuses
    /// a hard link, keep the plain replace.
    /// </remarks>
    public bool TryRetainLog(string logPath, string retainedPath)
    {
        if (!OperatingSystem.IsWindows())
        {
            return false;
        }

        try
        {
            return CreateHardLink(retainedPath, logPath, IntPtr.Zero);
        }
        catch (Exception ex) when (ex is DllNotFoundException or EntryPointNotFoundException)
        {
            return false;
        }
    }

    /// <inheritdoc />
    public void DeleteRetainedLog(string retainedPath) => System.IO.File.Delete(retainedPath);

    [DllImport("kernel32.dll", EntryPoint = "CreateHardLinkW", CharSet = CharSet.Unicode, ExactSpelling = true, SetLastError = true)]
    [DefaultDllImportSearchPaths(DllImportSearchPath.System32)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool CreateHardLink(string fileName, string existingFileName, IntPtr securityAttributes);
}
