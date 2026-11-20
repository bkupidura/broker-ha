FROM golang:1.26-alpine

WORKDIR /go/src/app
COPY . .

RUN apk add git

RUN go build -v .

RUN apk del git

CMD ["./brokerha"]
