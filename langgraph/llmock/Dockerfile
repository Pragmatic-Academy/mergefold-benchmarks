# llmock (github.com/Pragmatic-Academy/llmock): a mock LLM backend for the
# OpenAI, Claude and Gemini APIs that answers at once. Each benchmark step
# makes one request to it. It's built at a fixed commit, set by
# LLMOCK_VERSION, so that every run calls the same server.
FROM golang:1.27.5-alpine3.25

ARG LLMOCK_VERSION=c9896bd150ebec1eb50490b4bdabbdbd5ecc28e7
RUN CGO_ENABLED=0 go install github.com/Pragmatic-Academy/llmock/cmd/llmock@${LLMOCK_VERSION}

ENV LLMOCK_ADDR=:8080
EXPOSE 8080
# llmock logs every request as a line of JSON on stdout. At the benchmark's
# rates that is thousands of lines a second, so stdout is thrown away.
# Startup errors still show up in the exit code.
ENTRYPOINT ["sh", "-c", "exec llmock \"$@\" >/dev/null", "llmock"]
