package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"servicefederator/internal/store"
)

func main() {
	var path, cluster string
	flag.StringVar(&path, "db", "var/legacy-v1.db", "legacy database path")
	flag.StringVar(&cluster, "cluster", "consumer-legacy", "legacy consumer cluster")
	flag.Parse()
	records := []store.LegacyImport{
		{SourceCluster: "producer-east", Namespace: "default", Name: "catalog", ServiceUID: "catalog-v1", EndpointUID: "catalog-1", EndpointHost: "127.0.0.1", EndpointPort: 18081, ServicePort: 80},
		{SourceCluster: "producer-west", Namespace: "default", Name: "catalog", ServiceUID: "catalog-v2", EndpointUID: "catalog-2", EndpointHost: "127.0.0.1", EndpointPort: 18081, ServicePort: 80},
	}
	if err := store.CreateLegacyV1(context.Background(), path, cluster, records); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("created ServiceFederator v1 database at %s with %d original import rows\n", path, len(records))
}
