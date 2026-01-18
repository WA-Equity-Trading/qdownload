// Downloads market data from IQFeed into CSV or TSV files
package main

import (
	"context"
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apex/log"
	clilog "github.com/apex/log/handlers/cli"
	"github.com/apex/log/handlers/text"
	"gopkg.in/urfave/cli.v1"
)

type Config struct {
	protocol          string
	command           string
	startDate         string
	endDate           string
	outDirectory      string
	timeZone          string
	intervalType      string
	intervalLength    int
	parallelism       int
	tsv               bool
	detailedLogging   bool
	gzip              bool
	endTimestamp      bool
	useLabels         bool
	gcsBucket         string
	bqProjectID       string
	bqDatasetID       string
	bqLogTable        string
	sourceDir         string
	destinationDir    string
	gcsDestinationDir string
}

var (
	newProtocol = "6.0"

	config = Config{
		protocol:          "5.1",
		command:           "",
		startDate:         "",
		endDate:           "",
		outDirectory:      "data",
		timeZone:          "ET",
		intervalType:      "",
		intervalLength:    0,
		parallelism:       8,
		tsv:               false,
		detailedLogging:   false,
		gzip:              false,
		endTimestamp:      false,
		useLabels:         false,
		gcsBucket:         "",
		bqProjectID:       "",
		bqDatasetID:       "",
		bqLogTable:        "",
		sourceDir:         "",
		destinationDir:    "",
		gcsDestinationDir: "",
	}
)

func detailedLoggingEnabled(args []string) bool {
	for _, arg := range args {
		if arg == "-d" || arg == "--detailed-logging" {
			return true
		}
	}

	return false
}

func main() {
	detailedLogging := detailedLoggingEnabled(os.Args)
	setupLogging(detailedLogging)

	app := cli.NewApp()
	app.Name = "qdownload"
	app.Usage = "downloads historic market data from IQFeed"
	app.Version = "1.0.0"
	app.HideVersion = true
	app.ArgsUsage = "<symbols or symbols file>"

	app.Flags = []cli.Flag{
		cli.StringFlag{
			Name:        "start, s",
			Value:       "",
			Usage:       "start date filter: yyyymmdd",
			Destination: &config.startDate,
		},
		cli.StringFlag{
			Name:        "end, e",
			Value:       "",
			Usage:       "end date filter: yyyymmdd",
			Destination: &config.endDate,
		},
		cli.StringFlag{
			Name:        "out, o",
			Value:       "data",
			Usage:       "output directory",
			Destination: &config.outDirectory,
		},
		cli.StringFlag{
			Name:        "timezone, z",
			Value:       "ET",
			Usage:       "timestamps time zone",
			Destination: &config.timeZone,
		},
		cli.IntFlag{
			Name:        "parallelism, p",
			Value:       8,
			Usage:       "number of parallel downloads",
			Destination: &config.parallelism,
		},
		cli.BoolFlag{
			Name:        "tsv, t",
			Usage:       "use tab separator instead of comma",
			Destination: &config.tsv,
		},
		cli.BoolFlag{
			Name:        "detailed-logging, d",
			Usage:       "detailed log output",
			Destination: &config.detailedLogging,
		},
		cli.BoolFlag{
			Name:        "gzip, g",
			Usage:       "compress files with gzip",
			Destination: &config.gzip,
		},
		cli.BoolFlag{
			Name:        "end-timestamp, m",
			Usage:       "use end of bar timestamps instead of start",
			Destination: &config.endTimestamp,
		},
		cli.StringFlag{
			Name:        "gcs-bucket, b",
			Value:       "",
			Usage:       "GCS bucket name for uploading CSV files",
			Destination: &config.gcsBucket,
		},
		cli.StringFlag{
			Name:        "gcs-dest-dir",
			Value:       "",
			Usage:       "GCS destination directory (file_id) for uploads",
			Destination: &config.gcsDestinationDir,
		},
		cli.StringFlag{
			Name:        "bq-project, q",
			Value:       "",
			Usage:       "BigQuery project ID",
			Destination: &config.bqProjectID,
		},
		cli.StringFlag{
			Name:        "bq-dataset, a",
			Value:       "",
			Usage:       "BigQuery dataset ID",
			Destination: &config.bqDatasetID,
		},
		cli.StringFlag{
			Name:        "bq-log-table",
			Value:       "",
			Usage:       "BigQuery table for logging ingestion stats",
			Destination: &config.bqLogTable,
		},
	}

	app.Commands = []cli.Command{
		{
			Name:   "eod",
			Usage:  "Download EOD bars",
			Action: runCommand,
		},
		{
			Name:   "minute",
			Usage:  "Download minute bars",
			Action: runCommand,
		},
		{
			Name:   "tick",
			Usage:  "Download tick data",
			Action: runCommand,
		},
		{
			Name:      "interval",
			Usage:     "Download interval bars: <length> <seconds|volume|ticks>",
			Action:    runCommand,
			ArgsUsage: "<length> <type>",
			Before: func(c *cli.Context) error {
				if len(c.Args()) < 3 {
					return fmt.Errorf("incorrect number of interval parameters: %d", len(c.Args()))
				}

				config.intervalType = c.Args()[1]
				intervalLength, err := strconv.Atoi(c.Args()[0])
				config.intervalLength = intervalLength

				if config.intervalLength <= 0 {
					err = fmt.Errorf("incorrect interval length: %s", c.Args()[0])
				} else {
					err = mapIntervalType(config.intervalType, &config.intervalType)
				}

				if !config.endTimestamp {
					log.Infof("Using newer protocol required for bar start timestamps, "+
						"requiring at least IQFeed %s", newProtocol)
					config.protocol = newProtocol
					config.useLabels = true
				}

				return err
			},
		},
		{
			Name:   "upload",
			Usage:  "Upload existing CSV files to GCS",
			Action: runUploadCommand,
			Flags: []cli.Flag{
				cli.StringFlag{
					Name:        "source-dir, s",
					Value:       "",
					Usage:       "source directory containing CSV files",
					Destination: &config.sourceDir,
				},
				cli.StringFlag{
					Name:        "destination-dir, d",
					Value:       "",
					Usage:       "destination directory path in GCS bucket",
					Destination: &config.destinationDir,
				},
			},
		},
	}

	app.Action = showUsageWhenMissingCommand

	err := app.Run(os.Args)

	if err != nil {
		log.WithError(err).Error("Application error")
	}
}

func mapIntervalType(argument string, intervalType *string) error {
	arg := strings.ToUpper(argument)

	if strings.HasPrefix(arg, "S") {
		*intervalType = "S"
	} else if strings.HasPrefix(arg, "V") {
		*intervalType = "V"
	} else if strings.HasPrefix(arg, "T") {
		*intervalType = "T"
	} else {
		return fmt.Errorf("incorrect interval type: %s", argument)
	}

	return nil
}

func showUsageWhenMissingCommand(c *cli.Context) error {
	return showUsageWithError(c, "Command argument is missing")
}

func showUsageWithError(c *cli.Context, message string) error {
	_ = cli.ShowAppHelp(c)
	fmt.Println("")
	return cli.NewExitError(fmt.Sprintf("ERROR: %s", message), 2)
}

func runCommand(c *cli.Context) error {
	if c.NArg() == 0 {
		return showUsageWithError(c, "Comma separated symbols or symbols filename argument missing")
	}

	config.command = c.Command.Name
	createOutDirectory(config.outDirectory)
	symbols, err := getSymbols(c.Args()[len(c.Args())-1])
	if err != nil {
		return err
	}

	wg := start(symbols, &config)

	wg.Wait()
	return nil
}

func setupLogging(detailedLogging bool) {
	if detailedLogging {
		log.SetHandler(text.New(os.Stderr))
		log.SetLevel(log.DebugLevel)
	} else {
		log.SetHandler(clilog.New(os.Stderr))
	}
}

func createOutDirectory(outDirectory string) {
	err := os.MkdirAll(outDirectory, os.ModePerm)
	if err != nil {
		panic(err)
	}
}

func getSymbols(symbolsOrSymbolsFile string) ([]string, error) {
	var symbols []string

	if strings.Contains(symbolsOrSymbolsFile, ",") || !fileExists(symbolsOrSymbolsFile) {
		symbols = strings.Split(symbolsOrSymbolsFile, ",")
	} else {
		content, err := ioutil.ReadFile(symbolsOrSymbolsFile)
		if err != nil {
			return nil, err
		}
		textContent := string(content)
		symbols = strings.Split(string(textContent), "\n")
	}

	var sanitizedSymbols []string

	for _, symbol := range symbols {
		symbol = strings.Trim(symbol, " \r")
		if symbol != "" {
			sanitizedSymbols = append(sanitizedSymbols, symbol)
		}
	}

	log.WithFields(log.Fields{"symbols": len(sanitizedSymbols)}).Info("Read symbols")
	return sanitizedSymbols, nil
}

func start(symbols []string, config *Config) *sync.WaitGroup {
	symbolsQueue := make(chan string, len(symbols))

	for _, symbol := range symbols {
		symbolsQueue <- symbol
	}

	close(symbolsQueue)

	downloadFunc := getDownloadCommandFunction()
	wg := sync.WaitGroup{}

	log.Debug("Starting downloaders")

	for i := 0; i < config.parallelism; i++ {
		go downloader(symbolsQueue, &wg, config, downloadFunc)
		wg.Add(1)
	}

	return &wg
}

func getDownloadCommandFunction() DownloadFunc {
	switch strings.ToLower(config.command) {
	case "eod":
		return DownloadEod
	case "minute":
		return DownloadMinute
	case "tick":
		return DownloadTicks
	case "interval":
		return DownloadInterval
	}

	log.Fatalf("Unsupported download function: %s", config.command)
	return nil
}

func downloader(symbolsQueue <-chan string, wg *sync.WaitGroup, config *Config, downloadFunc DownloadFunc) {
	log.Debug("Downloader started")

	for symbol := range symbolsQueue {
		downloadFunc(symbol, config)
	}

	wg.Done()
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func runUploadCommand(c *cli.Context) error {
	if config.sourceDir == "" {
		return showUsageWithError(c, "Missing --source-dir flag")
	}

	if config.destinationDir == "" {
		return showUsageWithError(c, "Missing --destination-dir flag")
	}

	if config.gcsBucket == "" {
		return showUsageWithError(c, "GCS bucket not specified. Use --gcs-bucket flag")
	}

	folderPath := config.sourceDir
	fileID := config.destinationDir

	// Check if folder exists
	if !fileExists(folderPath) {
		return fmt.Errorf("folder does not exist: %s", folderPath)
	}

	// Read all CSV files from the folder
	files, err := ioutil.ReadDir(folderPath)
	if err != nil {
		return fmt.Errorf("failed to read folder: %w", err)
	}

	// Filter CSV files
	var csvFiles []string
	for _, file := range files {
		if !file.IsDir() && strings.HasSuffix(strings.ToLower(file.Name()), ".csv") {
			csvFiles = append(csvFiles, file.Name())
		}
	}

	if len(csvFiles) == 0 {
		return fmt.Errorf("no CSV files found in folder: %s", folderPath)
	}

	log.WithFields(log.Fields{"files": len(csvFiles)}).Info("Found CSV files to upload")

	// Upload files
	wg := sync.WaitGroup{}
	fileQueue := make(chan string, len(csvFiles))

	for _, filename := range csvFiles {
		fileQueue <- filename
	}
	close(fileQueue)

	// Use parallelism for uploads
	for i := 0; i < config.parallelism; i++ {
		go uploadWorker(fileQueue, &wg, folderPath, fileID, &config)
		wg.Add(1)
	}

	wg.Wait()
	log.Info("Upload completed")
	return nil
}

func uploadWorker(fileQueue <-chan string, wg *sync.WaitGroup, folderPath, fileID string, config *Config) {
	defer wg.Done()

	for filename := range fileQueue {
		csvPath := filepath.Join(folderPath, filename)
		symbol := GetSymbolFromFilename(filename)

		ctx := log.WithFields(log.Fields{
			"file": filename,
		})

		ctx.Info("Uploading to GCS")

		started := time.Now()
		err := UploadFileToGCS(csvPath, filename, fileID, config.gcsBucket)
		duration := time.Since(started).Milliseconds()

		if err != nil {
			ctx.WithError(err).Error("Failed to upload")
		} else {
			ctx.Info("Successfully uploaded")
		}

		// Log to BigQuery if configured
		if config.bqProjectID != "" && config.bqLogTable != "" {
			fileInfo, _ := os.Stat(csvPath)
			fileSize := int64(0)
			if fileInfo != nil {
				fileSize = fileInfo.Size()
			}

			rowCount, _ := CountCSVRows(csvPath)

			status := "success"
			errorMsg := ""
			if err != nil {
				status = "failed"
				errorMsg = err.Error()
			}

			gcsPath := fmt.Sprintf("gs://%s/%s/%s", config.gcsBucket, fileID, filename)

			ingestionLog := &IngestionLog{
				Timestamp:     time.Now().UTC(),
				FileID:        fileID,
				Symbol:        strings.ToUpper(symbol),
				DataType:      "upload",
				StartDate:     "",
				EndDate:       "",
				RowCount:      rowCount,
				FileSizeBytes: fileSize,
				Status:        status,
				DurationMs:    duration,
				ErrorMessage:  errorMsg,
				GCSPath:       gcsPath,
			}

			if logErr := LogIngestionToBigQuery(context.Background(), config.bqProjectID, config.bqDatasetID, config.bqLogTable, ingestionLog); logErr != nil {
				ctx.WithError(logErr).Warn("Failed to log ingestion to BigQuery")
			}
		}
	}
}
