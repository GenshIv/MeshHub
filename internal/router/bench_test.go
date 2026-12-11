package router

import (
	"fmt"
	"testing"
	"time"

	"meshhub/internal/registry"
)

func benchRouter(n int, b *testing.B) {
	reg := registry.NewRegistry(30 * time.Second)
	r := NewRouter(reg)

	for i := 1; i <= n; i++ {
		info := registry.ServiceInfo{
			ServiceID:  "users",
			InstanceID: fmt.Sprintf("users-00%d", i),
			Address:    fmt.Sprintf("localhost:%d081", 8+i),
			Methods:    []string{"users.get"},
		}
		reg.Register(info)
		reg.UpdateHeartbeat("users", fmt.Sprintf("users-00%d", i), time.Now())
	}

	req := &RouteRequest{
		Destination: "users",
		Method:      "users.get",
		Type:        "request",
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.RouteMessage(req)
	}
}

func BenchmarkRouter_SingleInstance(b *testing.B) {
	benchRouter(1, b)
}

func BenchmarkRouter_ThreeInstances(b *testing.B) {
	benchRouter(3, b)
}

func BenchmarkRouter_TenInstances(b *testing.B) {
	benchRouter(10, b)
}
