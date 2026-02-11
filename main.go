package main

import (
	"kenmec/schedule/jimmy/api"
	pb "kenmec/schedule/jimmy/protoGen"
	schedulemanager "kenmec/schedule/jimmy/scheduleManager"
	"log"
	"time"
)

func main() {
	sManager := schedulemanager.NewScheduleManager()

	grpcClient := api.NewGRPCClient("localhost:50051", sManager)
	go grpcClient.MaintainConnection()

	for !grpcClient.IsConnected() {
		log.Println("⏳ 等待 gRPC 連線...")
		time.Sleep(1 * time.Second)
	}
	go sManager.StartSchedule()

	sManager.OnStatusUpdate = func(active bool, remains []*pb.Mission) {

		grpcClient.SendMessage(&pb.ClientMessage{
			Payload: &pb.ClientMessage_RemainMission{
				RemainMission: &pb.MissionPayload{
					Missions: remains,
				},
			},
		})

		statusStr := "0"
		if active {
			statusStr = "1"
		}

		grpcClient.SendMessage(&pb.ClientMessage{
			Payload: &pb.ClientMessage_Status{
				Status: statusStr,
			},
		})
	}

	sManager.OnExecute = func(m *pb.Mission) {
		grpcClient.SendMessage(&pb.ClientMessage{
			Payload: &pb.ClientMessage_ExecuteMission{
				ExecuteMission: m,
			},
		})
	}

	select {}
}
