package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/crane"
	"github.com/sirupsen/logrus"
	"gopkg.in/yaml.v3"
)

var log = logrus.New()

type Config struct {
	Source      RegistryConfig `yaml:"source"`
	Destination RegistryConfig `yaml:"destination"`
	Images      []ImageConfig  `yaml:"images"`
	MigrateAll  bool           `yaml:"migrateAll"`
	Concurrency int            `yaml:"concurrency"`
	Retry       RetryConfig    `yaml:"retry"`
}

type RegistryConfig struct {
	Type       string `yaml:"type"` // "nexus" or "registry"
	URL        string `yaml:"url"`
	Username   string `yaml:"username"`
	Password   string `yaml:"password"`
	Repository string `yaml:"repository"` // Nexus만 사용
	Insecure   bool   `yaml:"insecure"`
}

type ImageConfig struct {
	Name string   `yaml:"name"`
	Tags []string `yaml:"tags"`
}

type RetryConfig struct {
	Attempts int           `yaml:"attempts"`
	Delay    time.Duration `yaml:"delay"`
}

func main() {
	configFile := flag.String("config", ".env", "Config file path")
	verbose := flag.Bool("verbose", false, "Verbose logging")
	dryRun := flag.Bool("dry-run", false, "Dry run mode")
	flag.Parse()

	if *verbose {
		log.SetLevel(logrus.DebugLevel)
	} else {
		log.SetLevel(logrus.InfoLevel)
	}
	log.SetFormatter(&logrus.TextFormatter{FullTimestamp: true})

	config, err := loadConfig(*configFile)
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	log.Info("Starting image migration...")
	log.Infof("Source (%s): %s", config.Source.Type, config.Source.URL)
	log.Infof("Destination (%s): %s", config.Destination.Type, config.Destination.URL)

	ctx := context.Background()

	migrator := &ImageMigrator{
		config: config,
		dryRun: *dryRun,
	}

	if config.MigrateAll {
		if err := migrator.MigrateAll(ctx); err != nil {
			log.Fatalf("Migration failed: %v", err)
		}
	} else {
		if err := migrator.MigrateSpecified(ctx); err != nil {
			log.Fatalf("Migration failed: %v", err)
		}
	}

	log.Info("Migration completed successfully!")
}

func loadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var config Config
	if err := yaml.Unmarshal(data, &config); err != nil {
		return nil, err
	}

	// 기본값
	if config.Concurrency == 0 {
		config.Concurrency = 5
	}
	if config.Retry.Attempts == 0 {
		config.Retry.Attempts = 3
	}
	if config.Retry.Delay == 0 {
		config.Retry.Delay = 5 * time.Second
	}

	// Type 기본값
	if config.Source.Type == "" {
		config.Source.Type = "nexus"
	}
	if config.Destination.Type == "" {
		config.Destination.Type = "registry"
	}

	return &config, nil
}

type ImageMigrator struct {
	config *Config
	dryRun bool
}

func (m *ImageMigrator) MigrateSpecified(ctx context.Context) error {
	var wg sync.WaitGroup
	sem := make(chan struct{}, m.config.Concurrency)
	errChan := make(chan error, len(m.config.Images)*10)

	for _, img := range m.config.Images {
		for _, tag := range img.Tags {
			wg.Add(1)
			go func(name, tag string) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()

				if err := m.migrateImage(ctx, name, tag); err != nil {
					errChan <- fmt.Errorf("failed to migrate %s:%s: %w", name, tag, err)
				}
			}(img.Name, tag)
		}
	}

	wg.Wait()
	close(errChan)

	var errors []error
	for err := range errChan {
		errors = append(errors, err)
	}

	if len(errors) > 0 {
		for _, err := range errors {
			log.Error(err)
		}
		return fmt.Errorf("%d images failed to migrate", len(errors))
	}

	return nil
}

func (m *ImageMigrator) MigrateAll(ctx context.Context) error {
	log.Info("Fetching all images from source...")

	images, err := m.listAllImages(ctx)
	if err != nil {
		return fmt.Errorf("failed to list images: %w", err)
	}

	log.Infof("Found %d images to migrate", len(images))

	var wg sync.WaitGroup
	sem := make(chan struct{}, m.config.Concurrency)
	errChan := make(chan error, len(images)*10)

	for _, img := range images {
		for _, tag := range img.Tags {
			wg.Add(1)
			go func(name, tag string) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()

				if err := m.migrateImage(ctx, name, tag); err != nil {
					errChan <- fmt.Errorf("failed to migrate %s:%s: %w", name, tag, err)
				}
			}(img.Name, tag)
		}
	}

	wg.Wait()
	close(errChan)

	var errors []error
	for err := range errChan {
		errors = append(errors, err)
	}

	if len(errors) > 0 {
		for _, err := range errors {
			log.Error(err)
		}
		return fmt.Errorf("%d images failed to migrate", len(errors))
	}

	return nil
}

func (m *ImageMigrator) migrateImage(ctx context.Context, name, tag string) error {
	sourceImage := m.buildImageURL(m.config.Source, name, tag)
	destImage := m.buildImageURL(m.config.Destination, name, tag)

	log.Infof("Migrating: %s -> %s", sourceImage, destImage)

	if m.dryRun {
		log.Infof("[DRY-RUN] Would migrate %s to %s", sourceImage, destImage)
		return nil
	}

	var lastErr error
	for attempt := 1; attempt <= m.config.Retry.Attempts; attempt++ {
		if attempt > 1 {
			log.Warnf("Retry attempt %d/%d for %s:%s",
				attempt, m.config.Retry.Attempts, name, tag)
			time.Sleep(m.config.Retry.Delay)
		}

		if err := m.copyImage(ctx, sourceImage, destImage); err != nil {
			lastErr = err
			log.Warnf("Attempt %d failed: %v", attempt, err)
			continue
		}

		log.Infof("✓ Successfully migrated %s:%s", name, tag)
		return nil
	}

	return fmt.Errorf("all retry attempts failed: %w", lastErr)
}

func (m *ImageMigrator) buildImageURL(cfg RegistryConfig, name, tag string) string {
	// URL에서 프로토콜 제거
	url := strings.TrimPrefix(cfg.URL, "http://")
	url = strings.TrimPrefix(url, "https://")

	if cfg.Type == "nexus" {
		return fmt.Sprintf("%s/%s:%s", url, name, tag)
	}

	// Docker Registry: registry-url/image:tag
	return fmt.Sprintf("%s/%s:%s", url, name, tag)
}

func (m *ImageMigrator) copyImage(ctx context.Context, src, dst string) error {
	options := []crane.Option{
		crane.WithContext(ctx),
	}

	// Source 인증
	if m.config.Source.Username != "" {
		options = append(options, crane.WithAuth(&authn.Basic{
			Username: m.config.Source.Username,
			Password: m.config.Source.Password,
		}))
	}

	// Destination 인증 (다른 credentials 사용 가능)
	if m.config.Destination.Username != "" {
		// Destination에 대한 별도 인증 처리
		// crane.Copy는 destination auth를 별도로 설정하기 어려우므로
		// 수동으로 처리해야 할 수 있음
	}

	// Insecure 설정
	if m.config.Source.Insecure || m.config.Destination.Insecure {
		tr := &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		}
		options = append(options, crane.WithTransport(tr))
		options = append(options, crane.Insecure)
	}

	// 이미지 복사
	if err := crane.Copy(src, dst, options...); err != nil {
		return err
	}

	return nil
}

func (m *ImageMigrator) listAllImages(ctx context.Context) ([]ImageConfig, error) {
	if m.config.Source.Type == "nexus" {
		return m.listNexusImages(ctx)
	}
	return m.listRegistryImages(ctx)
}

func (m *ImageMigrator) listNexusImages(ctx context.Context) ([]ImageConfig, error) {
	url := fmt.Sprintf("%s/service/rest/v1/components?repository=%s",
		m.config.Source.URL,
		m.config.Source.Repository)

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}

	req.SetBasicAuth(m.config.Source.Username, m.config.Source.Password)

	client := &http.Client{}
	if m.config.Source.Insecure {
		client.Transport = &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		}
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("nexus API returned %d: %s", resp.StatusCode, string(body))
	}

	var result struct {
		Items []struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		} `json:"items"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}

	imageMap := make(map[string][]string)
	for _, item := range result.Items {
		imageMap[item.Name] = append(imageMap[item.Name], item.Version)
	}

	var images []ImageConfig
	for name, tags := range imageMap {
		images = append(images, ImageConfig{
			Name: name,
			Tags: tags,
		})
	}

	return images, nil
}

func (m *ImageMigrator) listRegistryImages(ctx context.Context) ([]ImageConfig, error) {
	// Docker Registry V2 API
	url := strings.TrimPrefix(m.config.Source.URL, "http://")
	url = strings.TrimPrefix(url, "https://")

	catalogURL := fmt.Sprintf("http://%s/v2/_catalog", url)
	if !m.config.Source.Insecure {
		catalogURL = fmt.Sprintf("https://%s/v2/_catalog", url)
	}

	req, err := http.NewRequestWithContext(ctx, "GET", catalogURL, nil)
	if err != nil {
		return nil, err
	}

	if m.config.Source.Username != "" {
		req.SetBasicAuth(m.config.Source.Username, m.config.Source.Password)
	}

	client := &http.Client{}
	if m.config.Source.Insecure {
		client.Transport = &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		}
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("registry API returned %d: %s", resp.StatusCode, string(body))
	}

	var catalog struct {
		Repositories []string `json:"repositories"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&catalog); err != nil {
		return nil, err
	}

	// 각 repository의 태그 가져오기
	var images []ImageConfig
	for _, repo := range catalog.Repositories {
		tags, err := m.listImageTags(ctx, client, url, repo)
		if err != nil {
			log.Warnf("Failed to get tags for %s: %v", repo, err)
			continue
		}

		if len(tags) > 0 {
			images = append(images, ImageConfig{
				Name: repo,
				Tags: tags,
			})
		}
	}

	return images, nil
}

func (m *ImageMigrator) listImageTags(ctx context.Context, client *http.Client, registryURL, repo string) ([]string, error) {
	tagsURL := fmt.Sprintf("http://%s/v2/%s/tags/list", registryURL, repo)
	if !m.config.Source.Insecure {
		tagsURL = fmt.Sprintf("https://%s/v2/%s/tags/list", registryURL, repo)
	}

	req, err := http.NewRequestWithContext(ctx, "GET", tagsURL, nil)
	if err != nil {
		return nil, err
	}

	if m.config.Source.Username != "" {
		req.SetBasicAuth(m.config.Source.Username, m.config.Source.Password)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("tags API returned %d", resp.StatusCode)
	}

	var result struct {
		Tags []string `json:"tags"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}

	return result.Tags, nil
}
