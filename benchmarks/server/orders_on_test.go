// The same as orders_on.py, for a worker in Go: how fast is the order workflow of
// benchmarks/testing on a test server, and who spends the time?
//
// usage: orders_on KIND SERVER_BINARY AT_ONCE SECONDS, see orders_on.py
package bench

import (
	"context"
	"fmt"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/timeskipping"
	"go.temporal.io/sdk/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

type quiet struct{}

func (quiet) Debug(string, ...any) {}
func (quiet) Info(string, ...any)  {}
func (quiet) Warn(string, ...any)  {}
func (quiet) Error(string, ...any) {}

// Go's SDK has neither an environment for Temporal's test server nor its calls. Those
// that lock and unlock the time are empty both ways.
func startSkipping(t *testing.T, binary string) (client.Client, func(method string)) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := l.Addr().String()
	l.Close()
	server := exec.Command(binary, strings.Split(address, ":")[1])
	require.NoError(t, server.Start())
	t.Cleanup(func() { server.Process.Kill() })
	var c client.Client
	for range 100 {
		if c, err = client.Dial(client.Options{HostPort: address, Logger: quiet{}}); err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	require.NoError(t, err)
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	return c, func(method string) {
		require.NoError(t, conn.Invoke(context.Background(), "/temporal.api.testservice.v1.TestService/"+method, &emptypb.Empty{}, &emptypb.Empty{}))
	}
}

func serverCPU() (seconds float64, mb float64) {
	all, _ := filepath.Glob("/proc/[0-9]*/stat")
	for _, path := range all {
		text, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		f := strings.Fields(string(text[strings.LastIndex(string(text), ")")+1:]))
		if f[1] != strconv.Itoa(os.Getpid()) {
			continue
		}
		user, _ := strconv.Atoi(f[11])
		system, _ := strconv.Atoi(f[12])
		pages, _ := strconv.Atoi(f[21])
		seconds += float64(user+system) / 100
		mb += float64(pages) * 4096 / (1 << 20)
	}
	return
}

func myCPU() float64 {
	var u syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &u)
	return float64(u.Utime.Nano()+u.Stime.Nano()) / 1e9
}

func TestOrders(t *testing.T) {
	kind, binary := os.Getenv("KIND"), os.Getenv("SERVER")
	atOnce, _ := strconv.Atoi(os.Getenv("AT_ONCE"))
	seconds, _ := strconv.Atoi(os.Getenv("SECONDS"))
	ctx := context.Background()
	var c client.Client
	skip := func(string) {}
	options := testsuite.DevServerOptions{ExistingPath: binary, LogLevel: "never", ClientOptions: &client.Options{Logger: quiet{}}}
	switch kind {
	case "skipping":
		c, skip = startSkipping(t, binary)
	case "dev", "auto":
		start := timeskipping.StartDevServer
		if kind == "auto" {
			options.ExtraArgs = []string{"--time-skipping"}
			start = testsuite.StartDevServer
		}
		server, err := start(ctx, options)
		require.NoError(t, err)
		t.Cleanup(func() { server.Stop() })
		c = server.Client()
	}
	shops := &Activities{}
	shops.shop = shops.find
	work := func(c client.Client) {
		w := worker.New(c, "orders", worker.Options{})
		w.RegisterWorkflow(FulfillOrder)
		w.RegisterActivity(shops)
		require.NoError(t, w.Start())
		t.Cleanup(w.Stop)
	}
	clients := make([]client.Client, atOnce)
	for i := range clients {
		clients[i] = c
		if os.Getenv("NAMESPACES") == "" {
			continue
		}
		// Each has a namespace, and a clock, to itself.
		name := fmt.Sprintf("test-%d", i)
		_, err := c.WorkflowService().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
		require.NoError(t, err)
		clients[i], err = client.NewClientFromExisting(c, client.Options{Namespace: name, Logger: quiet{}})
		require.NoError(t, err)
		work(clients[i])
	}
	if os.Getenv("NAMESPACES") == "" {
		work(c)
	}

	var mu sync.Mutex
	var took []time.Duration
	orders := func(c client.Client, seed int64, until time.Time) {
		r := rand.New(rand.NewSource(seed))
		for time.Now().Before(until) {
			order := Order{ID: uuid.NewString()}
			for range r.Intn(20) + 1 {
				order.Lines = append(order.Lines, Line{r.Intn(20), r.Intn(5) + 1, r.Intn(10_000) + 1})
			}
			troubles := map[string]Trouble{}
			for i, name := range []string{"reserve", "charge", "ship", "release", "refund", "recall"} {
				troubles[name] = Trouble{r.Intn(4), r.Intn(2) == 0, i < 3 && r.Intn(8) == 7}
			}
			shop := NewShop(troubles)
			shops.byID.Store(order.ID, shop)
			begun := time.Now()
			o := client.StartWorkflowOptions{ID: order.ID, TaskQueue: "orders", WorkflowExecutionTimeout: 24 * time.Hour}
			if kind == "dev" {
				o.TimeSkippingConfig = &client.TimeSkippingConfig{Enabled: true}
			}
			run, err := c.ExecuteWorkflow(ctx, o, FulfillOrder, order)
			require.NoError(t, err)
			skip("UnlockTimeSkipping")
			var end string
			require.NoError(t, run.Get(ctx, &end))
			skip("LockTimeSkipping")
			spent := time.Since(begun)
			rightly(t, order, shop, end)
			if len(took)%200 == 0 { // it waited its hour
				d, err := c.DescribeWorkflowExecution(ctx, order.ID, "")
				require.NoError(t, err)
				if end == "shipped" {
					require.GreaterOrEqual(t, d.WorkflowExecutionInfo.ExecutionDuration.AsDuration(), time.Hour)
					require.Less(t, d.WorkflowExecutionInfo.ExecutionDuration.AsDuration(), 2*time.Hour)
				}
			}
			mu.Lock()
			took = append(took, spent)
			mu.Unlock()
			shops.byID.Delete(order.ID)
		}
	}
	all := func(until time.Time) {
		var wg sync.WaitGroup
		for i := range atOnce {
			wg.Add(1)
			go func() { defer wg.Done(); orders(clients[i], int64(i)+until.UnixNano(), until) }()
		}
		wg.Wait()
	}
	all(time.Now().Add(2 * time.Second)) // warms up
	took = nil
	before, _ := serverCPU()
	mine, begun := myCPU(), time.Now()
	all(begun.Add(time.Duration(seconds) * time.Second))
	wall, mineAfter := time.Since(begun), myCPU()
	after, mb := serverCPU()
	sort.Slice(took, func(i, j int) bool { return took[i] < took[j] })
	n := float64(len(took))
	fmt.Printf("{\"kind\": %q, \"binary\": %q, \"worker\": \"go\", \"at_once\": %d, \"namespaces\": %t, \"orders\": %.0f, \"a_minute\": %.0f, \"median_ms\": %.1f, \"p95_ms\": %.1f, \"server_cpu_ms\": %.2f, \"go_cpu_ms\": %.2f, \"server_mb\": %.0f}\n",
		kind, filepath.Base(binary), atOnce, os.Getenv("NAMESPACES") != "", n, n/wall.Minutes(), took[len(took)/2].Seconds()*1000, took[len(took)*95/100].Seconds()*1000,
		(after-before)/n*1000, (mineAfter-mine)/n*1000, mb)
}

// What the property of benchmarks/testing checks.
func rightly(t *testing.T, order Order, shop *Shop, end string) {
	total, paid := 0, -shop.refunded
	for _, line := range order.Lines {
		total += line.Quantity * line.Cents
	}
	for _, cents := range shop.charges {
		paid += cents
	}
	kept := shop.shipments - shop.recalled
	if end == "shipped" {
		require.Equal(t, []int{1, total}, []int{kept, paid})
	} else {
		require.Equal(t, []int{0, 0}, []int{kept, paid})
		require.Equal(t, NewShop(nil).stock, shop.stock)
	}
}
