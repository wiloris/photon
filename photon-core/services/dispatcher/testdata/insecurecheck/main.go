// insecurecheck — выпускная (не тестовая) сборка: печатает, принимает ли ParseConfig insecure_skip_verify.
// Запускается TestConfigR5_InsecureRejectedInReleaseBuild с тегом photon_insecure и без него.
package main

import (
	"fmt"

	"github.com/wiloris/photon/photon-core/services/dispatcher"
)

func main() {
	_, err := dispatcher.ParseConfig([]byte(`{"bridge":{"endpoint":"127.0.0.1:4443","session_token":"s","tls":{"insecure_skip_verify":true}}}`))
	// Go API: Config, собранный кодом, — те же правила в New (ADR-137 п. 1).
	_, nerr := dispatcher.New(dispatcher.Config{Endpoint: "127.0.0.1:4443", SessionToken: "s", TLS: dispatcher.TLSOptions{InsecureSkipVerify: true}})
	switch {
	case err != nil && nerr != nil:
		fmt.Println("rejected")
	case err == nil && nerr == nil:
		fmt.Println("accepted")
	default:
		fmt.Println("inconsistent", err, nerr)
	}
}
