package schedulemanager

import (
	"context"
	"fmt"
	pb "kenmec/schedule/jimmy/protoGen"
	"sort"
	"sync"
	"time"
)

type ScheduleManager struct {
	mu     sync.RWMutex
	ctx    context.Context
	cancel context.CancelFunc

	Missions []*pb.Mission

	active bool

	OnStatusUpdate func(active bool, remains []*pb.Mission)
	OnExecute      func(m *pb.Mission)
}

func NewScheduleManager() *ScheduleManager {
	ctx, cancel := context.WithCancel(context.Background())
	return &ScheduleManager{
		ctx:    ctx,
		cancel: cancel,
		active: false,

		Missions: make([]*pb.Mission, 0),
	}

}

func (sm *ScheduleManager) UpdateMission(data []*pb.Mission) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	sort.Slice(data, func(i, j int) bool {
		return data[i].StartTime < data[j].StartTime
	})

	sm.Missions = data
	sm.active = true
}

func (sm *ScheduleManager) ClearMission() {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.Missions = nil
}

func (sm *ScheduleManager) StartSchedule() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-sm.ctx.Done():
			return
		case <-ticker.C:
			sm.mu.RLock()
			shouldRun := sm.active && len(sm.Missions) > 0
			sm.mu.RUnlock()
			if shouldRun {
				sm.checkAndExecuteTasks()
			}

		}
	}

}

func (sm *ScheduleManager) Pause() {

	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.active = false
}
func (sm *ScheduleManager) Resume() {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.active = true
}

func (sm *ScheduleManager) checkAndExecuteTasks() {
	sm.mu.Lock()

	var isNowActive bool
	var currentRemain []*pb.Mission
	// changed := false

	if len(sm.Missions) == 0 {
		return
	}

	// 1. 取得現在的時分秒字串 (例如 "08:51:25")
	nowStr := time.Now().Format("15:04:05")
	fmt.Printf("current time: %v \n", nowStr)
	var remainingMissions []*pb.Mission
	executedCount := 0

	for _, m := range sm.Missions {
		// 假設你的 StartTime 格式是 ISO "2026-02-05T08:51:25.000Z"
		// 我們只取中間 T 之後的 8 位數 (08:51:25)
		taskTimeStr := ""
		if len(m.StartTime) >= 19 {
			taskTimeStr = m.StartTime[11:19] // 截取 "08:51:25"
		} else {
			taskTimeStr = m.StartTime
		}

		// 2. 判斷邏輯
		if taskTimeStr == nowStr {

			// 這邊把任務送到交管執行
			if sm.OnExecute != nil {
				fmt.Printf("🚀 [準點執行] AGV: %s, 時間: %s\n", m.AgvId, taskTimeStr)
				sm.OnExecute(m)
			}

			executedCount++

		} else if taskTimeStr < nowStr {

			// 時間已經過去了，不做任何事，也不放回 remainingMissions (等於丟棄)
			fmt.Printf("🗑️ [過期丟棄] AGV: %s, 任務時間 %s 已過期\n", m.AgvId, taskTimeStr)
		} else {
			// 時間還沒到：保留在清單中
			remainingMissions = append(remainingMissions, m)
		}
	}

	if executedCount > 0 || len(remainingMissions) != len(sm.Missions) {
		sm.Missions = remainingMissions
		//changed = true
	}

	if len(remainingMissions) == 0 {
		fmt.Printf("🤟🤟🤟🤟完成所有任務🤟🤟🤟🤟 \n")
		sm.active = false
		//changed = true
	}

	isNowActive = sm.active
	currentRemain = sm.Missions
	sm.mu.Unlock()

	if sm.OnStatusUpdate != nil {
		sm.OnStatusUpdate(isNowActive, currentRemain)
	}
}
