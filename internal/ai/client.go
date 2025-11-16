package ai

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/config"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/models"
	"go.uber.org/zap"
	"google.golang.org/genproto/googleapis/ai/generativelanguage/v1beta"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Client represents an AI client for content processing
type Client struct{
	config      config.AIConfig
	logger      *zap.Logger
	apiKeys     []string
	currentKey  int
	mu          sync.RWMutex
}

// NewClient creates a new AI client
func NewClient(cfg config.AIConfig, logger *zap.Logger) *Client {
	apiKeys := cfg.APIKeys
	if len(apiKeys) == 0 && cfg.APIKey != "" {
		apiKeys = []string{cfg.APIKey}
	}

	return &Client{
		config:     cfg,
		logger:     logger,
		apiKeys:    apiKeys,
		currentKey: 0,
	}
}

// Summarize generates a summary of the article content
func (c *Client) Summarize(ctx context.Context, content string) (string, error) {
	prompt := fmt.Sprintf(`Summarize the following article in 2-3 concise sentences, focusing on the key facts and government-related information:

Article:
%s

Summary:`, content)

	response, err := c.generateContent(ctx, prompt)
	if err != nil {
		return "", fmt.Errorf("failed to generate summary: %w", err)
	}

	return strings.TrimSpace(response), nil
}

// AnalyzeSentiment analyzes the sentiment of the article
func (c *Client) AnalyzeSentiment(ctx context.Context, content string) (*models.Sentiment, error) {
	prompt := fmt.Sprintf(`Analyze the sentiment of the following article. Provide:
1. Score (-1.0 to 1.0, where -1 is very negative, 0 is neutral, 1 is very positive)
2. Label (positive, negative, or neutral)
3. Confidence (0.0 to 1.0)
4. Subjectivity (0.0 to 1.0, where 0 is objective, 1 is subjective)

Respond in this exact format:
Score: [number]
Label: [positive/negative/neutral]
Confidence: [number]
Subjectivity: [number]

Article:
%s`, content)

	response, err := c.generateContent(ctx, prompt)
	if err != nil {
		return nil, fmt.Errorf("failed to analyze sentiment: %w", err)
	}

	return c.parseSentiment(response), nil
}

// ClassifyTopics classifies the article into topics
func (c *Client) ClassifyTopics(ctx context.Context, content string) ([]string, error) {
	prompt := fmt.Sprintf(`Classify the following article into relevant topics. Choose from:
government, politics, policy, economy, healthcare, education, defense, technology,
environment, justice, immigration, infrastructure, trade, security, legislation

Provide only the topic names, comma-separated.

Article:
%s

Topics:`, content)

	response, err := c.generateContent(ctx, prompt)
	if err != nil {
		return nil, fmt.Errorf("failed to classify topics: %w", err)
	}

	topics := strings.Split(response, ",")
	result := make([]string, 0, len(topics))
	for _, topic := range topics {
		if cleaned := strings.TrimSpace(topic); cleaned != "" {
			result = append(result, strings.ToLower(cleaned))
		}
	}

	return result, nil
}

// generateContent generates content using Google AI
func (c *Client) generateContent(ctx context.Context, prompt string) (string, error) {
	apiKey := c.getNextAPIKey()

	// Create gRPC connection
	conn, err := grpc.Dial("generativelanguage.googleapis.com:443",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return "", fmt.Errorf("failed to connect to AI service: %w", err)
	}
	defer conn.Close()

	client := generativelanguage.NewGenerativeServiceClient(conn)

	// Create request with timeout
	reqCtx, cancel := context.WithTimeout(ctx, c.config.Timeout)
	defer cancel()

	req := &generativelanguage.GenerateContentRequest{
		Model: fmt.Sprintf("models/%s", c.config.Model),
		Contents: []*generativelanguage.Content{
			{
				Parts: []*generativelanguage.Part{
					{
						Data: &generativelanguage.Part_Text{
							Text: prompt,
						},
					},
				},
			},
		},
		GenerationConfig: &generativelanguage.GenerationConfig{
			Temperature:     &c.config.Temperature,
			MaxOutputTokens: int32Ptr(int32(c.config.MaxTokens)),
		},
	}

	// Add API key to metadata
	reqCtx = addAPIKeyToContext(reqCtx, apiKey)

	// Make API call with retries
	var response *generativelanguage.GenerateContentResponse
	for attempt := 0; attempt <= c.config.MaxRetries; attempt++ {
		response, err = client.GenerateContent(reqCtx, req)
		if err == nil {
			break
		}

		if attempt < c.config.MaxRetries {
			c.logger.Warn("AI API call failed, retrying",
				zap.Int("attempt", attempt+1),
				zap.Error(err),
			)
			time.Sleep(time.Second * time.Duration(attempt+1))
		}
	}

	if err != nil {
		return "", fmt.Errorf("AI API call failed after retries: %w", err)
	}

	// Extract text from response
	if len(response.Candidates) == 0 || len(response.Candidates[0].Content.Parts) == 0 {
		return "", fmt.Errorf("empty response from AI")
	}

	textPart := response.Candidates[0].Content.Parts[0].GetText()
	return textPart, nil
}

// getNextAPIKey rotates through API keys for rate limiting
func (c *Client) getNextAPIKey() string {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.apiKeys) == 0 {
		return c.config.APIKey
	}

	key := c.apiKeys[c.currentKey]
	c.currentKey = (c.currentKey + 1) % len(c.apiKeys)
	return key
}

// parseSentiment parses sentiment analysis response
func (c *Client) parseSentiment(response string) *models.Sentiment {
	sentiment := &models.Sentiment{
		Score:        0.0,
		Label:        "neutral",
		Confidence:   0.0,
		Subjectivity: 0.0,
	}

	lines := strings.Split(response, "\n")
	for _, line := range lines {
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			continue
		}

		key := strings.TrimSpace(strings.ToLower(parts[0]))
		value := strings.TrimSpace(parts[1])

		switch key {
		case "score":
			fmt.Sscanf(value, "%f", &sentiment.Score)
		case "label":
			sentiment.Label = strings.ToLower(value)
		case "confidence":
			fmt.Sscanf(value, "%f", &sentiment.Confidence)
		case "subjectivity":
			fmt.Sscanf(value, "%f", &sentiment.Subjectivity)
		}
	}

	return sentiment
}

// Helper functions
func int32Ptr(i int32) *int32 {
	return &i
}

func addAPIKeyToContext(ctx context.Context, apiKey string) context.Context {
	// In production, implement proper API key authentication
	return ctx
}
