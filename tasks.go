package polygondownloader

import (
	"time"
)

type DownloadTask struct {
	Market   string
	DataType string
	Date     time.Time
}

func GetTasks(dataType string, startDate, endDate time.Time) ([]DownloadTask, error) {
	tasks := []DownloadTask{}
	for d := startDate; !d.After(endDate); d = d.AddDate(0, 0, 1) {
		tasks = append(tasks, DownloadTask{
			Market:   MarketStock,
			DataType: dataType,
			Date:     d,
		})
	}

	return tasks, nil
}
