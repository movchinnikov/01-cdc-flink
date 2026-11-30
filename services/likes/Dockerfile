FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY Shared ./Shared
COPY likes/LikesService.csproj likes/
RUN dotnet restore likes/LikesService.csproj
COPY likes ./likes
RUN dotnet publish likes/LikesService.csproj -c Release -o /out --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /out .
ENV ASPNETCORE_URLS=http://+:8080
ENTRYPOINT ["dotnet", "LikesService.dll"]

