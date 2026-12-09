//go:build !windows

package proxy

import (
	"fmt"
	"syscall"
)

// diskStat 返回当前目录所在文件系统的可用/总容量（GB 文本片段），失败返回空串。
func diskStat() string {
	var st syscall.Statfs_t
	if err := syscall.Statfs(".", &st); err != nil {
		return ""
	}
	avail := float64(st.Bavail) * float64(st.Bsize)
	total := float64(st.Blocks) * float64(st.Bsize)
	return fmt.Sprintf("disk_avail=%.1fGB/%.1fGB", avail/1e9, total/1e9)
}
