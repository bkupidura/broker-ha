FROM golang:1.26-alpine AS build

WORKDIR /go/src/app
COPY go.mod go.sum ./
RUN go mod download
COPY . .

RUN CGO_ENABLED=0 go build -v -trimpath -o /brokerha .

FROM gcr.io/distroless/static-debian13:nonroot

COPY --from=build /brokerha /brokerha

CMD ["/brokerha"]
