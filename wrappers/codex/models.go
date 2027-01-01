// SPDX-License-Identifier: MIT

package codex

import (
	"context"
	"errors"
	"io"

	"github.com/sessionbus/peer-common/modelcatalog"
)

type catalogOutput struct {
	io.Reader
	io.Closer
}

func (*Wrapper) Models(ctx context.Context) ([]string, error) {
	child, input, output, err := startNative(modelcatalog.Command(ctx, "codex", "app-server", "--stdio"))
	if err != nil {
		return nil, err
	}
	client := newAppClient(input, catalogOutput{Reader: io.LimitReader(output, modelcatalog.OutputLimit), Closer: output}, nil, nil)
	defer func() {
		_ = client.close()
		modelcatalog.WaitAfterEOF(child.Done(), child.abort)
		_ = output.Close()
		<-client.done
	}()
	if err = client.initialize(ctx, "Sessionbus model discovery"); err != nil {
		return nil, err
	}
	models := []string{}
	cursors := map[string]bool{}
	cursor := ""
	for len(cursors) < 32 {
		var page struct {
			Data []struct {
				Model string `json:"model"`
			} `json:"data"`
			NextCursor *string `json:"nextCursor"`
		}
		params := map[string]any{"limit": 100, "includeHidden": false}
		if cursor != "" {
			params["cursor"] = cursor
		}
		if err = client.call(ctx, "model/list", params, &page); err != nil {
			return nil, err
		}
		if page.Data == nil {
			return nil, errors.New("invalid Codex model catalog")
		}
		for _, model := range page.Data {
			models = append(models, model.Model)
		}
		if page.NextCursor == nil || *page.NextCursor == "" {
			return models, nil
		}
		cursor = *page.NextCursor
		if cursors[cursor] {
			return nil, errors.New("repeated Codex model catalog cursor")
		}
		cursors[cursor] = true
	}
	return nil, errors.New("Codex model catalog page limit exceeded")
}
