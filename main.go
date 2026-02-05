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
	sManager.StartSchedule()
	sManager.OnStatusUpdate = func(active bool, remains []*pb.Mission) {

	}
	select {}
}
