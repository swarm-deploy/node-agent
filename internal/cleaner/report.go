package cleaner

// Report contains the result of a Docker cleanup run.
type Report struct {
	ContainersDeleted        int
	ContainersReclaimedBytes uint64
	ImagesDeleted            int
	ImagesReclaimedBytes     uint64
}
