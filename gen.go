package back

//go:generate go run github.com/ogen-go/ogen/cmd/ogen --target oas -package oas --clean api/openapi.yaml
//go:generate go run api/jsonify.go api/openapi.yaml api/openapi.json
