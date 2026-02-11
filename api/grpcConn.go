package api

import (
	"context"
	"io"
	"log"
	"sync"
	"time"

	pb "kenmec/schedule/jimmy/protoGen"
	schedulemanager "kenmec/schedule/jimmy/scheduleManager"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

type GRPCClinet struct {
	address        string
	conn           *grpc.ClientConn
	client         pb.ScheduleServiceClient
	stream         pb.ScheduleService_ScheduleStreamingClient
	mu             sync.RWMutex
	ctx            context.Context
	cancel         context.CancelFunc
	reconnectDelay time.Duration
	maxRetries     int
	isConnected    bool

	sManager *schedulemanager.ScheduleManager
}

func NewGRPCClient(address string, sm *schedulemanager.ScheduleManager) *GRPCClinet {
	ctx, cancel := context.WithCancel(context.Background())

	return &GRPCClinet{
		address:        address,
		ctx:            ctx,
		cancel:         cancel,
		reconnectDelay: 5 * time.Second,
		maxRetries:     -1,

		sManager: sm,
	}
}

func (g *GRPCClinet) Connect() error {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.conn != nil {
		g.conn.Close()
	}

	kacp := keepalive.ClientParameters{
		Time:                10 * time.Second,
		Timeout:             3 * time.Second,
		PermitWithoutStream: true,
	}

	conn, err := grpc.NewClient(
		g.address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithKeepaliveParams(kacp),
	)

	if err != nil {
		return err
	}

	g.conn = conn
	g.client = pb.NewScheduleServiceClient(conn)
	g.isConnected = true

	stream, err := g.client.ScheduleStreaming(g.ctx)
	if err != nil {
		g.conn.Close()
		g.isConnected = false
		return err
	}
	g.stream = stream

	log.Println("✅ gRPC 連線成功")
	return nil

}

func (g *GRPCClinet) SendMessage(msg *pb.ClientMessage) error {
	g.mu.RLock()
	defer g.mu.RUnlock()

	if !g.isConnected || g.stream == nil {
		return io.EOF
	}

	return g.stream.Send(msg)
}

func (g *GRPCClinet) ReceiveMessage() {
	for {
		g.mu.RLock()
		stream := g.stream
		connected := g.isConnected
		g.mu.RUnlock()

		if !connected || stream == nil {
			time.Sleep(1 * time.Second)
			continue
		}

		msg, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				log.Println("❌ 伺服器關閉連線")
			} else {
				log.Printf("❌ 接收訊息錯誤: %v", err)
			}
			g.mu.Lock()
			g.isConnected = false
			g.mu.Unlock()
			break
		}

		log.Printf("📨 收到訊息: %+v", msg)

		switch m := msg.Payload.(type) {
		case *pb.ServerMessage_Missions:

			g.sManager.UpdateMission(m.Missions.Missions)

		case *pb.ServerMessage_Command:
			switch m.Command {
			case "pause":
				g.sManager.Pause()
			case "resume":
				g.sManager.Resume()
			case "clear":
				g.sManager.ClearMission()
			}
			// log.Printf("⚙️ 收到指令 (Request ID: %s): %s", msg.RequestId, m.Command)
		default:
			log.Printf("❓ 收到未定義的訊息類型: %T", m)
		}

	}
}

func (g *GRPCClinet) MaintainConnection() {
	retryCount := 0
	for {
		select {
		case <-g.ctx.Done():
			return
		default:
		}

		if !g.isConnected {
			log.Printf("🔄 嘗試重新連線... (第 %d 次)", retryCount+1)

			if err := g.Connect(); err != nil {
				log.Printf("❌ 重連失敗: %v，%v 秒後重試...", err, g.reconnectDelay.Seconds())
				time.Sleep(g.reconnectDelay)
				retryCount++
				continue
			}
			retryCount++

			go g.ReceiveMessage()
		}
		time.Sleep(1 * time.Second)
	}

}

func (g *GRPCClinet) IsConnected() bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.isConnected
}

func (g *GRPCClinet) Close() {
	g.cancel()
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.conn != nil {
		g.conn.Close()
	}
	g.isConnected = false
}
