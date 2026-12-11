#In order to change environment from development, send --build-arg env=qa|production to docker build command
FROM alpine:3.11.3
RUN apk add --no-cache bash gawk sed grep bc coreutils
ARG env=dev
ENV ENV=$env
ADD redis-job-orchestrator /
RUN mkdir /config/
ADD config/* /config/
CMD ["sh", "-c", "/redis-job-orchestrator"]
