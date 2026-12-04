package httpapi

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/lukmi/messaging-service/internal/cache"
	"github.com/lukmi/messaging-service/internal/config"
	"github.com/lukmi/messaging-service/internal/kafka"
	"github.com/lukmi/messaging-service/internal/middleware"
	"github.com/lukmi/messaging-service/internal/model"
	"github.com/lukmi/messaging-service/internal/repository"
	"github.com/lukmi/messaging-service/internal/response"
	"github.com/lukmi/messaging-service/internal/service"
	"github.com/lukmi/messaging-service/internal/websocket"
)

const MaxBodyBytes = 1024 * 1024 // 1 MB payload limit

type Handler struct {
	cfg       *config.Config
	repo      repository.Repository
	service   *service.Service
	hub       *websocket.Hub
	cache     cache.Cache
	publisher kafka.EventPublisher
}

func New(cfg *config.Config, repo repository.Repository, svc *service.Service, hub *websocket.Hub, c cache.Cache, publisher kafka.EventPublisher) *Handler {
	return &Handler{
		cfg:       cfg,
		repo:      repo,
		service:   svc,
		hub:       hub,
		cache:     c,
		publisher: publisher,
	}
}

func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", h.healthz)
	mux.HandleFunc("/readyz", h.readyz)
	mux.HandleFunc("/metrics", h.metrics)
	mux.HandleFunc("/api/v1/ws", h.ws)
	mux.HandleFunc("/api/v1/conversations", h.conversations)
	mux.HandleFunc("/api/v1/conversations/", h.conversation)

	authMiddleware := middleware.Auth(h.cfg, nil)
	userRateLimit := middleware.RateLimitByUser(h.cfg.RateLimitUserPerMinute)
	ipRateLimit := middleware.RateLimitByIP(h.cfg.RateLimitIPPerMinute)
	return middleware.RequestID(middleware.Logging(nil)(ipRateLimit(authMiddleware(userRateLimit(mux)))))
}

func (h *Handler) metrics(w http.ResponseWriter, r *http.Request) {
	if h.cfg.IsProduction() {
		providedToken := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if h.cfg.MetricsBearerToken == "" ||
			!strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") ||
			subtle.ConstantTimeCompare([]byte(providedToken), []byte(h.cfg.MetricsBearerToken)) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			response.Error(w, http.StatusUnauthorized, "unauthorized")
			return
		}
	}
	provider, ok := h.repo.(repository.OutboxStatsProvider)
	if !ok {
		response.Error(w, http.StatusServiceUnavailable, "metrics unavailable")
		return
	}
	stats, err := provider.OutboxStats(r.Context())
	if err != nil {
		response.Error(w, http.StatusServiceUnavailable, "metrics unavailable")
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	output := kafka.OutboxMetricsText() + fmt.Sprintf(
		"# HELP lukmi_outbox_pending Current pending outbox events.\n# TYPE lukmi_outbox_pending gauge\nlukmi_outbox_pending %d\n"+
			"# HELP lukmi_outbox_processing Current processing outbox events.\n# TYPE lukmi_outbox_processing gauge\nlukmi_outbox_processing %d\n"+
			"# HELP lukmi_outbox_published Current published outbox events.\n# TYPE lukmi_outbox_published gauge\nlukmi_outbox_published %d\n"+
			"# HELP lukmi_outbox_failed Current failed outbox events.\n# TYPE lukmi_outbox_failed gauge\nlukmi_outbox_failed %d\n"+
			"# HELP lukmi_outbox_retry_count_total Total recorded outbox retries.\n# TYPE lukmi_outbox_retry_count_total counter\nlukmi_outbox_retry_count_total %d\n"+
			"# HELP lukmi_outbox_oldest_pending_age_seconds Age of the oldest pending outbox event.\n# TYPE lukmi_outbox_oldest_pending_age_seconds gauge\nlukmi_outbox_oldest_pending_age_seconds %.3f\n",
		stats.Pending, stats.Processing, stats.Published, stats.Failed, stats.Retries, stats.OldestPendingAge,
	)
	_, _ = w.Write([]byte(output))
}

func (h *Handler) healthz(w http.ResponseWriter, _ *http.Request) {
	response.JSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) readyz(w http.ResponseWriter, r *http.Request) {
	if err := h.repo.Ping(r.Context()); err != nil {
		response.Error(w, http.StatusServiceUnavailable, "service unavailable")
		return
	}
	if h.cache != nil {
		if err := h.cache.Ping(r.Context()); err != nil {
			response.Error(w, http.StatusServiceUnavailable, "service unavailable")
			return
		}
	}
	if checker, ok := h.publisher.(kafka.ReadinessChecker); ok {
		if err := checker.Ready(r.Context()); err != nil {
			response.Error(w, http.StatusServiceUnavailable, "service unavailable")
			return
		}
	}
	response.JSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (h *Handler) ws(w http.ResponseWriter, r *http.Request) {
	userID := middleware.GetUserID(r.Context())
	h.hub.ServeHTTP(w, r, userID)
}

func (h *Handler) conversations(w http.ResponseWriter, r *http.Request) {
	userID := middleware.GetUserID(r.Context())

	switch r.Method {
	case http.MethodPost:
		r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)
		var input struct {
			Type      string   `json:"conversation_type"`
			MemberIDs []string `json:"member_ids"`
		}
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			response.Error(w, http.StatusBadRequest, "invalid conversation json payload")
			return
		}
		conv, err := h.service.CreateConversation(r.Context(), userID, input.Type, input.MemberIDs)
		if err != nil {
			h.writeError(w, err)
			return
		}
		response.JSON(w, http.StatusCreated, conv)

	case http.MethodGet:
		limit, err := parseLimit(r.URL.Query().Get("limit"), 50)
		if err != nil {
			response.Error(w, http.StatusBadRequest, err.Error())
			return
		}
		cursor := r.URL.Query().Get("cursor")

		convs, nextCursor, err := h.service.ListConversations(r.Context(), userID, cursor, limit)
		if err != nil {
			h.writeError(w, err)
			return
		}

		res := map[string]any{"conversations": convs}
		if nextCursor != "" {
			res["next_cursor"] = nextCursor
		}
		response.JSON(w, http.StatusOK, res)

	default:
		response.Error(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (h *Handler) conversation(w http.ResponseWriter, r *http.Request) {
	userID := middleware.GetUserID(r.Context())
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")

	if len(parts) < 4 {
		response.Error(w, http.StatusNotFound, "resource not found")
		return
	}

	conversationID := parts[3]

	if len(parts) == 4 {
		if r.Method == http.MethodGet {
			conv, err := h.service.GetConversation(r.Context(), userID, conversationID)
			if err != nil {
				h.writeError(w, err)
				return
			}
			response.JSON(w, http.StatusOK, conv)
			return
		}
		response.Error(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	switch parts[4] {
	case "members":
		if r.Method == http.MethodGet {
			members, err := h.service.GetMembers(r.Context(), userID, conversationID)
			if err != nil {
				h.writeError(w, err)
				return
			}
			response.JSON(w, http.StatusOK, map[string]any{"members": members})
			return
		}
		response.Error(w, http.StatusMethodNotAllowed, "method not allowed")

	case "leave":
		if r.Method == http.MethodPost {
			if err := h.service.LeaveConversation(r.Context(), userID, conversationID); err != nil {
				h.writeError(w, err)
				return
			}
			response.JSON(w, http.StatusOK, map[string]string{"status": "left_conversation"})
			return
		}
		response.Error(w, http.StatusMethodNotAllowed, "method not allowed")

	case "messages":
		h.handleMessages(w, r, userID, conversationID, parts[5:])

	case "read":
		if r.Method == http.MethodPost {
			r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)
			var input struct {
				MessageID string `json:"message_id"`
			}
			_ = json.NewDecoder(r.Body).Decode(&input)
			if input.MessageID == "" {
				response.Error(w, http.StatusBadRequest, "message_id required")
				return
			}
			read, err := h.service.MarkRead(r.Context(), userID, conversationID, input.MessageID)
			if err != nil {
				h.writeError(w, err)
				return
			}
			response.JSON(w, http.StatusOK, read)
			return
		}
		response.Error(w, http.StatusMethodNotAllowed, "method not allowed")

	default:
		response.Error(w, http.StatusNotFound, "resource not found")
	}
}

func (h *Handler) handleMessages(w http.ResponseWriter, r *http.Request, userID, conversationID string, subParts []string) {
	if len(subParts) == 0 {
		switch r.Method {
		case http.MethodGet:
			limit, err := parseLimit(r.URL.Query().Get("limit"), 50)
			if err != nil {
				response.Error(w, http.StatusBadRequest, err.Error())
				return
			}
			cursor := r.URL.Query().Get("cursor")

			messages, nextCursor, err := h.service.SyncMessages(r.Context(), userID, conversationID, cursor, limit)
			if err != nil {
				h.writeError(w, err)
				return
			}

			res := map[string]any{"messages": messages}
			if nextCursor != "" {
				res["next_cursor"] = nextCursor
			}
			response.JSON(w, http.StatusOK, res)

		case http.MethodPost:
			r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)
			var input model.Message
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
				response.Error(w, http.StatusBadRequest, "invalid message json body")
				return
			}
			created, err := h.service.SendMessage(r.Context(), userID, conversationID, input)
			if err != nil {
				h.writeError(w, err)
				return
			}
			response.JSON(w, http.StatusCreated, created)

		default:
			response.Error(w, http.StatusMethodNotAllowed, "method not allowed")
		}
		return
	}

	messageID := subParts[0]

	if len(subParts) == 1 {
		if r.Method == http.MethodDelete {
			if err := h.service.DeleteMessage(r.Context(), userID, conversationID, messageID); err != nil {
				h.writeError(w, err)
				return
			}
			response.JSON(w, http.StatusOK, map[string]string{"status": "deleted"})
			return
		}
		response.Error(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	if len(subParts) == 2 && subParts[1] == "read" {
		if r.Method == http.MethodPost {
			read, err := h.service.MarkRead(r.Context(), userID, conversationID, messageID)
			if err != nil {
				h.writeError(w, err)
				return
			}
			response.JSON(w, http.StatusOK, read)
			return
		}
		response.Error(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	response.Error(w, http.StatusNotFound, "resource not found")
}

func (h *Handler) writeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, repository.ErrNotFound):
		response.Error(w, http.StatusNotFound, "resource not found")
	case errors.Is(err, repository.ErrNotMember):
		response.Error(w, http.StatusForbidden, "access denied: not a conversation member")
	case errors.Is(err, repository.ErrUnauthorized):
		response.Error(w, http.StatusForbidden, "unauthorized operation")
	case errors.Is(err, service.ErrInvalidMessage), errors.Is(err, service.ErrInvalidReference), errors.Is(err, repository.ErrInvalidCursor):
		response.Error(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, repository.ErrAlreadyExists):
		response.Error(w, http.StatusConflict, "resource already exists")
	default:
		response.Error(w, http.StatusInternalServerError, "internal server error")
	}
}

func parseLimit(raw string, fallback int) (int, error) {
	if raw == "" {
		return fallback, nil
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit <= 0 || limit > 100 {
		return 0, fmt.Errorf("invalid limit parameter: must be integer between 1 and 100")
	}
	return limit, nil
}
