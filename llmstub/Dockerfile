# llmstub (github.com/Pragmatic-Academy/llmstub): a stub LLM backend for the
# OpenAI, Claude and Gemini APIs that answers at once. With LLMSTUB=true each
# engine's steps make one request to its Claude endpoint, POST /v1/messages,
# instead of sleeping 10 ms. Built at a fixed commit (LLMSTUB_VERSION) so
# every run calls the same server.
FROM golang:1.27.5-alpine3.25

ARG LLMSTUB_VERSION=6eed59aa5ec207557b5d3dbfef889b5ce0c7372d
RUN CGO_ENABLED=0 go install github.com/Pragmatic-Academy/llmstub/cmd/llmstub@${LLMSTUB_VERSION}

ENV LLMSTUB_ADDR=:8080
EXPOSE 8080
# llmstub logs every request as a line of JSON on stdout: thousands a second
# under load, so stdout is thrown away. A failed start shows in the exit code.
ENTRYPOINT ["sh", "-c", "exec llmstub \"$@\" >/dev/null", "llmstub"]
