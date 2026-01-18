package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/storage"
	"github.com/apex/log"
)

// UploadToGCS uploads a CSV file to Google Cloud Storage
func UploadToGCS(ctx context.Context, csvPath, bucketName, objectPath string) error {
	client, err := storage.NewClient(ctx)
	if err != nil {
		return fmt.Errorf("storage.NewClient: %w", err)
	}
	defer client.Close()

	// Open the CSV file
	file, err := os.Open(csvPath)
	if err != nil {
		return fmt.Errorf("os.Open: %w", err)
	}
	defer file.Close()

	// Create bucket handle and object
	bucket := client.Bucket(bucketName)
	obj := bucket.Object(objectPath)

	// Upload the file
	wc := obj.NewWriter(ctx)
	if _, err = io.Copy(wc, file); err != nil {
		return fmt.Errorf("io.Copy: %w", err)
	}
	if err := wc.Close(); err != nil {
		return fmt.Errorf("Writer.Close: %w", err)
	}

	return nil
}

// UploadFileToGCS uploads a file to GCS with the original filename in a specified folder
// Retries up to 3 times on transient errors
func UploadFileToGCS(csvPath, filename, fileID, bucketName string) error {
	const maxRetries = 3
	var lastErr error

	for attempt := 1; attempt <= maxRetries; attempt++ {
		err := uploadFileToGCSAttempt(csvPath, filename, fileID, bucketName)
		if err == nil {
			return nil
		}

		lastErr = err
		if attempt < maxRetries {
			backoff := time.Duration(attempt*2) * time.Second
			log.WithFields(log.Fields{
				"file":    filename,
				"attempt": attempt,
				"backoff": backoff,
			}).Warn("Upload failed, retrying...")
			time.Sleep(backoff)
		}
	}

	return fmt.Errorf("failed after %d attempts: %w", maxRetries, lastErr)
}

func uploadFileToGCSAttempt(csvPath, filename, fileID, bucketName string) error {
	ctx := context.Background()
	client, err := storage.NewClient(ctx)
	if err != nil {
		return fmt.Errorf("storage.NewClient: %w", err)
	}
	defer client.Close()

	// Open the CSV file
	file, err := os.Open(csvPath)
	if err != nil {
		return fmt.Errorf("os.Open: %w", err)
	}
	defer file.Close()

	// Create object path: fileID/filename (keeping original filename)
	objectPath := fmt.Sprintf("%s/%s", fileID, filename)

	// Create bucket handle and object
	bucket := client.Bucket(bucketName)
	obj := bucket.Object(objectPath)

	// Upload the file
	wc := obj.NewWriter(ctx)
	if _, err = io.Copy(wc, file); err != nil {
		return fmt.Errorf("io.Copy: %w", err)
	}
	if err := wc.Close(); err != nil {
		return fmt.Errorf("Writer.Close: %w", err)
	}

	log.WithFields(log.Fields{
		"path": objectPath,
	}).Debug("Uploaded to GCS")

	return nil
}

// LoadFromGCS loads data from GCS into BigQuery
func LoadFromGCS(ctx context.Context, projectID, datasetID, tableID, gcsURI string) error {
	client, err := bigquery.NewClient(ctx, projectID)
	if err != nil {
		return fmt.Errorf("bigquery.NewClient: %w", err)
	}
	defer client.Close()

	// Get dataset and table references
	dataset := client.Dataset(datasetID)
	table := dataset.Table(tableID)

	// Create the GCS reference
	gcsRef := bigquery.NewGCSReference(gcsURI)
	gcsRef.SourceFormat = bigquery.CSV
	gcsRef.SkipLeadingRows = 1 // Skip header row
	gcsRef.AutoDetect = true   // Auto-detect schema

	// Create the load job
	loader := table.LoaderFrom(gcsRef)
	loader.WriteDisposition = bigquery.WriteAppend

	// Run the load job
	job, err := loader.Run(ctx)
	if err != nil {
		return fmt.Errorf("loader.Run: %w", err)
	}

	// Wait for the job to complete
	status, err := job.Wait(ctx)
	if err != nil {
		return fmt.Errorf("job.Wait: %w", err)
	}

	if err := status.Err(); err != nil {
		return fmt.Errorf("job status error: %w", err)
	}

	return nil
}

// AddIngestionTimeToCSV adds an ingestion_time column to the CSV file
func AddIngestionTimeToCSV(csvPath string) error {
	// Read the original CSV file
	file, err := os.Open(csvPath)
	if err != nil {
		return fmt.Errorf("os.Open: %w", err)
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return fmt.Errorf("ReadAll: %w", err)
	}

	if len(records) == 0 {
		return fmt.Errorf("empty CSV file")
	}

	// Add ingestion_time column to header
	records[0] = append(records[0], "ingestion_time")

	// Current timestamp
	ingestionTime := time.Now().UTC().Format(time.RFC3339)

	// Add ingestion_time value to all data rows
	for i := 1; i < len(records); i++ {
		records[i] = append(records[i], ingestionTime)
	}

	// Write back to the file
	file.Close() // Close the read handle

	outFile, err := os.Create(csvPath)
	if err != nil {
		return fmt.Errorf("os.Create: %w", err)
	}
	defer outFile.Close()

	writer := csv.NewWriter(outFile)
	err = writer.WriteAll(records)
	if err != nil {
		return fmt.Errorf("WriteAll: %w", err)
	}
	writer.Flush()

	return writer.Error()
}

// ProcessAndUpload handles the full workflow: add ingestion time, upload to GCS, load to BigQuery
func ProcessAndUpload(csvPath, symbol, dataType string, config *Config) error {
	if config.gcsBucket == "" {
		// Skip if GCS bucket not configured
		return nil
	}

	ctx := context.Background()

	// Setup log context
	ctx_log := log.WithFields(log.Fields{
		"symbol": strings.ToUpper(symbol),
	})

	// Add ingestion_time column
	if err := AddIngestionTimeToCSV(csvPath); err != nil {
		ctx_log.WithError(err).Error("Failed to add ingestion_time")
		return err
	}

	// Generate GCS object path: raw/YYYY-MM-DD/dataType/SYMBOL.csv
	today := time.Now().Format("2006-01-02")
	objectPath := fmt.Sprintf("raw/%s/%s/%s.csv", today, dataType, strings.ToUpper(symbol))

	// Upload to GCS
	ctx_log.Debug("Uploading to GCS")
	if err := UploadToGCS(ctx, csvPath, config.gcsBucket, objectPath); err != nil {
		ctx_log.WithError(err).Error("Failed to upload to GCS")
		return err
	}

	// If BigQuery is configured, load from GCS
	if config.bqProjectID != "" && config.bqDatasetID != "" {
		// Generate table name based on symbol and data type
		tableName := fmt.Sprintf("%s_%s", strings.ToUpper(symbol), dataType)
		// Make table name BigQuery-compatible (replace special chars)
		tableName = strings.ReplaceAll(tableName, "/", "_")
		tableName = strings.ReplaceAll(tableName, "-", "_")

		gcsURI := fmt.Sprintf("gs://%s/%s", config.gcsBucket, objectPath)

		ctx_log.WithFields(log.Fields{
			"table": tableName,
		}).Debug("Loading into BigQuery")

		if err := LoadFromGCS(ctx, config.bqProjectID, config.bqDatasetID, tableName, gcsURI); err != nil {
			ctx_log.WithError(err).Error("Failed to load to BigQuery")
			return err
		}

		ctx_log.Info("Successfully uploaded to GCS and BigQuery")
	} else {
		ctx_log.Info("Successfully uploaded to GCS")
	}

	return nil
}

// GetDataType extracts the data type from the config
func GetDataType(config *Config) string {
	switch config.command {
	case "eod":
		return "eod"
	case "minute":
		return "minute"
	case "tick":
		return "tick"
	case "interval":
		return fmt.Sprintf("interval_%d%s", config.intervalLength, config.intervalType)
	default:
		return "unknown"
	}
}

// GetSymbolFromFilename extracts the symbol from a CSV filename
func GetSymbolFromFilename(filename string) string {
	// Remove extension
	name := strings.TrimSuffix(filename, filepath.Ext(filename))
	// Remove .gz if present
	name = strings.TrimSuffix(name, ".gz")
	// Remove extension again if it was .csv.gz
	name = strings.TrimSuffix(name, filepath.Ext(name))
	return name
}

// IngestionLog represents a log entry for file ingestion
type IngestionLog struct {
	Timestamp     time.Time `bigquery:"timestamp"`
	FileID        string    `bigquery:"file_id"`
	Symbol        string    `bigquery:"symbol"`
	DataType      string    `bigquery:"data_type"`
	StartDate     string    `bigquery:"start_date"`
	EndDate       string    `bigquery:"end_date"`
	RowCount      int64     `bigquery:"row_count"`
	FileSizeBytes int64     `bigquery:"file_size_bytes"`
	Status        string    `bigquery:"status"`
	DurationMs    int64     `bigquery:"duration_ms"`
	ErrorMessage  string    `bigquery:"error_message"`
	GCSPath       string    `bigquery:"gcs_path"`
}

// LogIngestionToBigQuery logs ingestion statistics to BigQuery
func LogIngestionToBigQuery(ctx context.Context, projectID, datasetID, tableID string, log *IngestionLog) error {
	client, err := bigquery.NewClient(ctx, projectID)
	if err != nil {
		return fmt.Errorf("bigquery.NewClient: %w", err)
	}
	defer client.Close()

	inserter := client.Dataset(datasetID).Table(tableID).Inserter()
	if err := inserter.Put(ctx, log); err != nil {
		return fmt.Errorf("inserter.Put: %w", err)
	}

	return nil
}

// CountCSVRows counts the number of data rows in a CSV file (excluding header)
func CountCSVRows(filePath string) (int64, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return 0, err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	count := int64(-1) // Start at -1 to exclude header

	for {
		_, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return 0, err
		}
		count++
	}

	return count, nil
}
