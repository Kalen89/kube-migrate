package kubeclient

import (
	"context"

	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

// Keep the normal HTTP timeout for CRUD. The eviction watch has its own deadline.
type migrationClient struct {
	client.Client
	streams client.WithWatch
}

func (c *migrationClient) Watch(ctx context.Context, list client.ObjectList, opts ...client.ListOption) (watch.Interface, error) {
	return c.streams.Watch(ctx, list, opts...)
}

// ConnectMigrationEngine wires the API requests, watches and admission probes.
func ConnectMigrationEngine(engine *nodemigrate.Engine, o nodemigrate.Options) error {
	restConfig, err := RESTConfig(o)
	if err != nil {
		return err
	}
	requests, err := client.New(restConfig, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		return err
	}
	streamConfig := rest.CopyConfig(restConfig)
	streamConfig.Timeout = 0
	streams, err := client.NewWithWatch(streamConfig, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		return err
	}
	engine.Client = &migrationClient{Client: requests, streams: streams}
	probeConfig := rest.CopyConfig(restConfig)
	probeConfig.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:kube-system:statefulset-controller", Groups: []string{"system:masters"}}
	engine.AdmissionProbe, err = client.New(probeConfig, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		return err
	}
	engine.AdmissionProbes = newAdmissionProbeProvider(probeConfig, engine.Client, engine.AdmissionProbe)
	engine.LogStream = PodLogStream(restConfig)
	engine.UsePodInspector()
	return nil
}
