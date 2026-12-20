package processor

import (
	"context"
	"errors"
	"fmt"

	"github.com/TicketsBot-cloud/common/encryption"
	"github.com/TicketsBot-cloud/gdpr-worker/internal/database"
)

var errNoTokenKeyring = errors.New("whitelabel token keyring not configured")

// Returns an empty token when the guild has no usable whitelabel bot, so the caller falls back to the public bot.
func whitelabelTokenLookup(keyring *encryption.Keyring) func(context.Context, uint64) (string, error) {
	return func(ctx context.Context, guildId uint64) (string, error) {
		botId, found, err := database.Client.WhitelabelGuilds.GetBotByGuild(ctx, guildId)
		if err != nil {
			return "", fmt.Errorf("looking up whitelabel bot: %w", err)
		}
		if !found {
			return "", nil
		}

		if keyring == nil {
			return "", errNoTokenKeyring
		}

		bot, err := database.Client.Whitelabel.GetByBotId(ctx, botId)
		if err != nil {
			return "", fmt.Errorf("loading whitelabel bot %d: %w", botId, err)
		}
		if bot.BotId == 0 {
			return "", nil
		}

		token, err := keyring.ResolveStored(bot.BotId, bot.Token, bot.TokenCiphertext, bot.TokenKeyVersion)
		if errors.Is(err, encryption.ErrMissingToken) {
			return "", nil
		}
		if err != nil {
			return "", fmt.Errorf("reading token of whitelabel bot %d: %w", botId, err)
		}

		return token, nil
	}
}
