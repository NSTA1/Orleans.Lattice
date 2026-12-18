# Runtime-only image for the local multi-silo rig. The silo and producer are
# published on the host by build-images.ps1 (restoring inside a container needs
# NuGet access the host already has), so this image only copies the output.
# Build context: the publish directory of ONE app; APP_DLL names its entry point.
FROM mcr.microsoft.com/dotnet/aspnet:10.0
ARG APP_DLL
ENV APP_DLL=${APP_DLL}
WORKDIR /app
COPY . .
ENTRYPOINT ["sh", "-c", "exec dotnet \"$APP_DLL\""]
