ARG NODE_BUILD_IMAGE=node:22.12-bullseye
ARG OPENAPI_BUILD_IMAGE=openapitools/openapi-generator-cli:v5.4.0
ARG BASE_IMAGE=alpine:3.21.3

FROM scratch AS lookout-yarn-cache

FROM ${OPENAPI_BUILD_IMAGE} AS OPENAPI

COPY internal/lookoutui /project/internal/lookoutui
COPY pkg/api/*.swagger.json /project/pkg/api/
COPY pkg/api/binoculars/*.swagger.json /project/pkg/api/binoculars/
COPY pkg/api/schedulerobjects/*.swagger.json /project/pkg/api/schedulerobjects/
COPY internal/lookout/swagger.yaml /project/internal/lookout/swagger.yaml
RUN ./project/internal/lookoutui/openapi.sh

FROM ${NODE_BUILD_IMAGE} AS NODE
COPY --from=OPENAPI /project/internal/lookoutui /lookoutui/
WORKDIR /lookoutui
RUN --mount=type=bind,from=lookout-yarn-cache,target=/yarn-seed \
    --mount=type=cache,target=/yarn-cache,sharing=locked \
    if [ -f /yarn-seed/packages.tar ]; then tar -xf /yarn-seed/packages.tar -C /yarn-cache; fi && \
    YARN_CACHE_FOLDER=/yarn-cache yarn install --immutable
ARG VITE_APP_VERSION=dev
ARG VITE_APP_COMMIT=unknown
ARG VITE_APP_BUILD_TIME=unknown
ENV VITE_APP_VERSION=$VITE_APP_VERSION \
    VITE_APP_COMMIT=$VITE_APP_COMMIT \
    VITE_APP_BUILD_TIME=$VITE_APP_BUILD_TIME
RUN yarn build

FROM ${BASE_IMAGE}
RUN addgroup -S -g 2000 armada && adduser -S -u 1000 armada -G armada
LABEL org.opencontainers.image.title=lookout
LABEL org.opencontainers.image.description="Lookout"
LABEL org.opencontainers.image.url=https://hub.docker.com/r/gresearch/lookout
USER armada
COPY --from=NODE /lookoutui/build/ /app/internal/lookoutui/build
COPY lookout /app/
COPY config/lookout/config.yaml /app/config/lookout/config.yaml
COPY lookoutingester /app/
COPY config/lookoutingester/ /app/config/lookoutingester
COPY config/logging.yaml /app/config/logging.yaml
WORKDIR /app
ENTRYPOINT ["./lookout"]
