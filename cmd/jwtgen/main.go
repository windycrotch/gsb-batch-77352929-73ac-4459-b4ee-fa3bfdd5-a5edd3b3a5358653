// Command jwtgen prints a signed HS256 JWT for local end-to-end testing of the
// signup/authenticated Socket.IO path. It uses the same JWT_SECRET_KEY and
// claims shape as the real Google-callback/signup flow.
//
//	JWT_SECRET_KEY=dev-secret go run ./cmd/jwtgen -id google-uid-1 -email alice@example.test
package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/dgrijalva/jwt-go"
)

func main() {
	id := flag.String("id", "test-user-id", "user id (session 'id')")
	email := flag.String("email", "test@example.com", "user email (session 'email')")
	name := flag.String("name", "Test User", "display name")
	ttl := flag.Duration("ttl", 2*time.Hour, "token lifetime")
	flag.Parse()

	secret := os.Getenv("JWT_SECRET_KEY")
	if secret == "" {
		secret = "local-dev-jwt-secret"
		fmt.Fprintln(os.Stderr, "JWT_SECRET_KEY unset; using insecure local default")
	}

	claims := jwt.MapClaims{
		"id":         *id,
		"user_email": *email,
		"user_name":  *name,
		"exp":        time.Now().Add(*ttl).Unix(),
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signed, err := token.SignedString([]byte(secret))
	if err != nil {
		fmt.Fprintln(os.Stderr, "sign token:", err)
		os.Exit(1)
	}
	fmt.Println(signed)
}
