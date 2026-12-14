package cmds

import (
	"github.com/AtomiCloud/nitrite.tin/lib/count"
	"github.com/AtomiCloud/nitrite.tin/lib/encryptor"
	"github.com/AtomiCloud/nitrite.tin/lib/otelredis"
	"github.com/AtomiCloud/nitrite.tin/lib/poller"
	"github.com/AtomiCloud/nitrite.tin/lib/pool"
	"github.com/rs/xid"
	"github.com/urfave/cli/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"os"
	"time"
)

func (state *State) Poller(c *cli.Context) error {

	ctx := c.Context

	kubectlCfg, err := rest.InClusterConfig()
	if err != nil {
		panic(err.Error())
	}
	// creates the clientset
	clientset, err := kubernetes.NewForConfig(kubectlCfg)
	if err != nil {
		panic(err.Error())
	}

	// get pod name and namespace
	podName := os.Getenv("POD_NAME")
	podNamespace := os.Getenv("POD_NAMESPACE")

	// panic if pod name or namespace is not set
	if podName == "" || podNamespace == "" {
		panic("POD_NAME or POD_NAMESPACE environment variable is not set")
	}

	// retrieve pod UID
	currentPod, err := clientset.CoreV1().Pods(podNamespace).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		panic(err.Error())
	}

	channel := make(chan string)
	uniqueID := xid.New().String()

	mainRedis := otelredis.New(state.Config.Cache["main"])
	streamRedis := otelredis.New(state.Config.Cache["stream"])
	liveRedis := otelredis.New(state.Config.Cache["live"])

	countReader := count.New(state.Config.Buffer, &mainRedis, state.Logger, state.Ps, state.Location)

	// Read-only view of the userData pool: the job creator picks a random token
	// per job for helium's mobile stream. ktmb client + creds are unused by Pick.
	poolEncr := encryptor.NewSymEncryptor[string](state.Config.Encryptor.Key, state.Logger)
	tokenPool := pool.New(nil, &mainRedis, state.Logger, state.Config.Pool.Key, poolEncr, nil)

	job := poller.NewHeliumJobCreator(clientset, state.Config.Poller.Pollee, state.Config.App, state.Logger, podName, currentPod.UID, &tokenPool, state.Config.Poller.ShardSize)
	trigger := poller.NewTrigger(channel, state.Logger, &streamRedis, state.Config.Stream, state.Config.Poller, state.OtelConfigurator, state.Psm)

	p := poller.NewPoller(channel, job, trigger, state.Logger, state.Psm, state.Ps, countReader, state.Config.Poller.MaxStreams,
		poller.NewRedisLiveStore(&liveRedis), poller.Tiers{
			BoostKey:      state.Config.Poller.BoostKey,
			MaxBoost:      state.Config.Poller.MaxBoostStreams,
			MaxLight:      state.Config.Poller.MaxLightStreams,
			GenerationKey: state.Config.Poller.GenerationKey,
			MinGeneration: time.Duration(state.Config.Poller.MinGenerationSeconds) * time.Second,
			Light: poller.PollProfile{
				Name:      "light",
				ShardSize: state.Config.Poller.LightShardSize,
				Delay:     state.Config.Poller.LightDelay,
			},
		})

	err = p.Start(ctx, uniqueID)

	if err != nil {
		state.Logger.Error().Ctx(ctx).Err(err).Msg("Failed to start poller")
		return err
	}
	return nil
}
