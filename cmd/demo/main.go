package main

import (
	"errors"
	"log"
	"os"

	"github.com/NARUBROWN/spine"
	"github.com/NARUBROWN/spine/cmd/demo/application"
)

func main() {
	if err := run(); err != nil {
		// 종료 기한 초과는 정상 종료와 구분되는 종료 코드로 보고합니다.
		if errors.Is(err, spine.ErrShutdownTimeout) {
			log.Printf("[Demo] Shutdown exceeded the configured timeout: %v", err)
			os.Exit(2)
		}
		log.Fatal(err)
	}
}

func run() error {
	app, options, err := application.BuildApplication()
	if err != nil {
		return err
	}
	if err := app.Validate(options); err != nil {
		return err
	}
	return app.Run(options)
}
