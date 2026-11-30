FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY Shared ./Shared
COPY posts/PostsService.csproj posts/
RUN dotnet restore posts/PostsService.csproj
COPY posts ./posts
RUN dotnet publish posts/PostsService.csproj -c Release -o /out --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /out .
ENV ASPNETCORE_URLS=http://+:8080
ENTRYPOINT ["dotnet", "PostsService.dll"]

