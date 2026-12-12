package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type Notifier struct {
	discordWebhook string
	tgBotToken     string
	tgChatID       string
	client         *http.Client
}

func New(discordWebhook, tgBotToken, tgChatID string) *Notifier {
	return &Notifier{
		discordWebhook: strings.TrimSpace(discordWebhook),
		tgBotToken:     strings.TrimSpace(tgBotToken),
		tgChatID:       strings.TrimSpace(tgChatID),
		client:         &http.Client{Timeout: 8 * time.Second},
	}
}

func (n *Notifier) Enabled() bool {
	return n.discordWebhook != "" || (n.tgBotToken != "" && n.tgChatID != "")
}

func (n *Notifier) Send(ctx context.Context, title, message string) error {
	if !n.Enabled() {
		return nil
	}
	var errs []string
	if n.discordWebhook != "" {
		if err := n.sendDiscord(ctx, title, message); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if n.tgBotToken != "" && n.tgChatID != "" {
		if err := n.sendTelegram(ctx, title+"\n"+message); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("notify: %s", strings.Join(errs, "; "))
	}
	return nil
}

func (n *Notifier) sendDiscord(ctx context.Context, title, message string) error {
	body, _ := json.Marshal(map[string]any{
		"content": fmt.Sprintf("**%s**\n%s", title, message),
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.discordWebhook, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := n.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("discord HTTP %d", resp.StatusCode)
	}
	return nil
}

func (n *Notifier) sendTelegram(ctx context.Context, text string) error {
	body, _ := json.Marshal(map[string]any{
		"chat_id":                  n.tgChatID,
		"text":                     text,
		"disable_web_page_preview": true,
	})
	endpoint := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", n.tgBotToken)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := n.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("telegram HTTP %d", resp.StatusCode)
	}
	return nil
}
