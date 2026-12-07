// Package examples shows native Laravel queue registration.
package examples

import (
	rabbitmq "github.com/abdulsalamalkhatib96/laravel-go-queue-rabbitmq"
	laravel "go.laravel.com"
)

func Configure(opts laravel.Options) laravel.Options {
	opts.Packages = append(opts.Packages, rabbitmq.NewPackage())
	return opts
}
