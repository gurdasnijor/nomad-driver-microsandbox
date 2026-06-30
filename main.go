// Command nomad-driver-microsandbox is a Nomad task driver plugin that runs
// tasks as Microsandbox microVMs (libkrun) instead of containers.
//
// It is a standard HashiCorp go-plugin: build it as a single binary, drop it
// in the Nomad client's plugin_dir, and enable it with a `plugin` block.
package main

import (
	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/nomad/plugins"

	"github.com/jamescorbett/nomad-driver-microsandbox/microsandbox"
)

func main() {
	plugins.Serve(factory)
}

// factory returns a new instance of the microsandbox driver plugin.
func factory(log hclog.Logger) interface{} {
	return microsandbox.NewPlugin(log)
}
