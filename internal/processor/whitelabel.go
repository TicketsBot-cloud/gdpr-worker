package processor

import (
	"context"
	"errors"
	"fmt"

	"github.com/TicketsBot-cloud/common/encryption"
	"github.com/TicketsBot-cloud/gdpr-worker/internal/export"
)

var errNoTokenKeyring = errors.New("whitelabel token keyring not configured")

// Every whitelabel bot of the guild is returned, since a stale row may sit next to the live one.
// Unreadable tokens are reported in the error while the readable ones are still returned.
func whitelabelTokenLookup(db export.Querier, keyring *encryption.Keyring) func(context.Context, uint64) ([]string, error) {
	return func(ctx context.Context, guildId uint64) ([]string, error) {
		rows, err := db.Query(ctx, `
SELECT w."bot_id", w."token", w."token_ciphertext", w."token_key_version"
FROM whitelabel_guilds g
JOIN whitelabel w ON w."bot_id" = g."bot_id"
WHERE g."guild_id" = $1
ORDER BY w."bot_id";`, guildId)
		if err != nil {
			return nil, fmt.Errorf("looking up whitelabel bots: %w", err)
		}
		defer rows.Close()

		var tokens []string
		var errs []error
		for rows.Next() {
			var botId uint64
			var legacy *string
			var sealed []byte
			var version *int16
			if err := rows.Scan(&botId, &legacy, &sealed, &version); err != nil {
				return tokens, errors.Join(append(errs, fmt.Errorf("reading whitelabel bot row: %w", err))...)
			}

			if keyring == nil {
				errs = append(errs, fmt.Errorf("whitelabel bot %d: %w", botId, errNoTokenKeyring))
				continue
			}

			token, err := keyring.ResolveStored(botId, legacy, sealed, version)
			if errors.Is(err, encryption.ErrMissingToken) {
				continue
			}
			if err != nil {
				errs = append(errs, fmt.Errorf("reading token of whitelabel bot %d: %w", botId, err))
				continue
			}

			tokens = append(tokens, token)
		}
		if err := rows.Err(); err != nil {
			errs = append(errs, fmt.Errorf("looking up whitelabel bots: %w", err))
		}

		return tokens, errors.Join(errs...)
	}
}
