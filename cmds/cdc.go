package cmds

import (
	"github.com/AtomiCloud/nitrite.tin/lib/cdc"
	"github.com/rs/xid"
	"github.com/urfave/cli/v2"
)

func (state *State) Cdc(c *cli.Context) error {
	if state.idleWithoutAuth(c, "cdc", true) {
		return nil
	}
	state.Logger.Info().Msg("Starting Count Syncer")

	mainRedis := state.Redis("main")
	streamRedis := state.Redis("stream")

	cdc := cdc.NewCdc(&mainRedis, &streamRedis, state.Config.Cdc, state.Config.Stream, state.Logger, state.OtelConfigurator, state.Psm, state.Ps, state.Credential)

	uniqueID := xid.New().String()

	state.MarkReady()
	err := cdc.Start(c.Context, uniqueID)
	if err != nil {
		return err
	}
	return nil
}
