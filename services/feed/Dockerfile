FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY Shared ./Shared
COPY feed/FeedService.csproj feed/
RUN dotnet restore feed/FeedService.csproj
COPY feed ./feed
RUN dotnet publish feed/FeedService.csproj -c Release -o /out --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /out .
ENV ASPNETCORE_URLS=http://+:8080
ENTRYPOINT ["dotnet", "FeedService.dll"]

