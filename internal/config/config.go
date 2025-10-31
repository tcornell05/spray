package config

// Config holds all configuration for the spray tool
type Config struct {
	// GCS Configuration
	GCSBucket string
	GCSPrefix string
	StartDate string

	// Filtering
	JQSelect       string
	Filter         string
	ScrambleFields string
	ScramblePrefix string
	ScrambleSuffix string

	// Augmentation
	AugmentPath string
	AugmentJSON string

	// HTTP Configuration
	EndpointURL   string
	Method        string
	BearerToken   string
	CustomHeaders string

	// Rate Control
	RPS int

	// Performance
	PrefetchCount int

	// Caching
	NoCache  bool
	CacheDir string

	// Output
	Verbose     bool
	AutoConfirm bool
	Pretty      bool
	Random      bool
}
