package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true // 개발 환경을 위해 모든 origin 허용
	},
}

type AudioBuffer struct {
	buffer    []byte
	timestamp time.Time
	mu        sync.Mutex
}

var (
	// 다른 서버로 전송할 WebSocket 연결
	wsClient     *websocket.Conn
	wsClientLock sync.Mutex
)

// WebSocket 클라이언트 연결 관리
func connectToServer() error {
	wsClientLock.Lock()
	defer wsClientLock.Unlock()

	if wsClient != nil {
		return nil
	}

	var err error
	wsClient, _, err = websocket.DefaultDialer.Dial("ws://0.0.0.0:5050/ws", nil)
	if err != nil {
		return fmt.Errorf("failed to connect to server: %v", err)
	}

	// 연결 성공 로그
	log.Printf("Successfully connected to ws://0.0.0.0:5050/ws")
	return nil
}

// WebSocket 클라이언트로 데이터 전송
func sendToServer(data []byte) error {
	wsClientLock.Lock()
	defer wsClientLock.Unlock()

	if wsClient == nil {
		return fmt.Errorf("websocket client not connected")
	}

	return wsClient.WriteMessage(websocket.BinaryMessage, data)
}

func newAudioBuffer() *AudioBuffer {
	return &AudioBuffer{
		buffer:    make([]byte, 0),
		timestamp: time.Now(),
	}
}

func (ab *AudioBuffer) append(data []byte) {
	ab.mu.Lock()
	defer ab.mu.Unlock()
	ab.buffer = append(ab.buffer, data...)
}

func (ab *AudioBuffer) reset() {
	ab.mu.Lock()
	defer ab.mu.Unlock()
	ab.buffer = make([]byte, 0)
	ab.timestamp = time.Now()
}

func (ab *AudioBuffer) getBuffer() []byte {
	ab.mu.Lock()
	defer ab.mu.Unlock()
	return ab.buffer
}

func createWAVData(data []byte, sampleRate int) ([]byte, error) {
	// WAV 헤더 생성
	header := &bytes.Buffer{}

	// RIFF 청크
	header.WriteString("RIFF")
	binary.Write(header, binary.LittleEndian, uint32(len(data)+36)) // 파일 크기
	header.WriteString("WAVE")

	// fmt 청크
	header.WriteString("fmt ")
	binary.Write(header, binary.LittleEndian, uint32(16))           // fmt 청크 크기
	binary.Write(header, binary.LittleEndian, uint16(1))            // 오디오 포맷 (1 = PCM)
	binary.Write(header, binary.LittleEndian, uint16(1))            // 채널 수 (1 = 모노)
	binary.Write(header, binary.LittleEndian, uint32(sampleRate))   // 샘플레이트
	binary.Write(header, binary.LittleEndian, uint32(sampleRate*2)) // 바이트레이트 (sampleRate * numChannels * bytesPerSample)
	binary.Write(header, binary.LittleEndian, uint16(2))            // 블록 얼라인 (numChannels * bytesPerSample)
	binary.Write(header, binary.LittleEndian, uint16(16))           // 비트 뎁스

	// 데이터 청크
	header.WriteString("data")
	binary.Write(header, binary.LittleEndian, uint32(len(data)))

	// 디버깅을 위한 로그 추가
	log.Printf("WAV Header Info:")
	log.Printf("- Total Size: %d bytes", len(data)+36)
	log.Printf("- Data Size: %d bytes", len(data))
	log.Printf("- Sample Rate: %d Hz", sampleRate)
	log.Printf("- Channels: 1 (mono)")
	log.Printf("- Bits Per Sample: 16")
	log.Printf("- Block Align: 2")
	log.Printf("- Byte Rate: %d", sampleRate*2)

	// WAV 데이터 생성 (헤더 + 오디오 데이터)
	wavData := append(header.Bytes(), data...)
	return wavData, nil
}

func handleWebSocket(w http.ResponseWriter, r *http.Request) {
	// 웹소켓 연결 업그레이드
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("Failed to upgrade connection: %v", err)
		return
	}
	defer conn.Close()

	// 다른 서버에 연결
	if err := connectToServer(); err != nil {
		log.Printf("Warning: Failed to connect to target server: %v", err)
	}

	log.Printf("New client connected from %s", conn.RemoteAddr())

	// 오디오 버퍼 초기화
	audioBuffer := newAudioBuffer()
	ticker := time.NewTicker(5 * time.Second) // 5초로 변경
	defer ticker.Stop()

	// 핑퐁 체크를 위한 타이머
	pingTicker := time.NewTicker(30 * time.Second)
	defer pingTicker.Stop()

	// 클라이언트 종료 시그널을 위한 채널
	done := make(chan struct{})
	defer close(done)

	// 핑퐁 처리를 위한 고루틴
	go func() {
		for {
			select {
			case <-done:
				return
			case <-pingTicker.C:
				if err := conn.WriteMessage(websocket.TextMessage, []byte("ping")); err != nil {
					log.Printf("Failed to send ping: %v", err)
					return
				}
			}
		}
	}()

	// 메인 처리 루프
	for {
		select {
		case <-ticker.C:
			// 5초마다 버퍼의 데이터를 WAV로 변환하여 전송
			buffer := audioBuffer.getBuffer()
			if len(buffer) > 0 {
				log.Printf("Processing audio buffer with size: %d bytes", len(buffer))

				// PCM 데이터 검증
				if len(buffer)%2 != 0 {
					log.Printf("Warning: Invalid PCM data size (not aligned to 16-bit samples): %d bytes", len(buffer))
					audioBuffer.reset()
					continue
				}

				// WAV 데이터 생성
				wavData, err := createWAVData(buffer, 16000)
				if err != nil {
					log.Printf("Failed to create WAV data: %v", err)
					audioBuffer.reset()
					continue
				}

				// WAV 파일 구조 검증
				if len(wavData) < 44 { // WAV 헤더는 최소 44바이트
					log.Printf("Error: Invalid WAV data size: %d bytes", len(wavData))
					audioBuffer.reset()
					continue
				}

				// WAV 파일 로컬에 저장
				timestamp := time.Now()
				filename := fmt.Sprintf("recordings/audio_%s.wav", timestamp.Format("20060102_150405"))

				// 디렉토리 생성
				if err := os.MkdirAll("recordings", 0755); err != nil {
					log.Printf("Failed to create recordings directory: %v", err)
					audioBuffer.reset()
					continue
				}

				// WAV 파일 저장
				if err := os.WriteFile(filename, wavData, 0644); err != nil {
					log.Printf("Failed to save WAV file: %v", err)
					audioBuffer.reset()
					continue
				}
				log.Printf("Saved WAV file: %s", filename)

				// 저장된 WAV 파일을 읽어서 전송
				fileData, err := os.ReadFile(filename)
				if err != nil {
					log.Printf("Failed to read WAV file: %v", err)
					audioBuffer.reset()
					continue
				}

				// WAV 파일 데이터를 다른 서버로 전송
				if err := wsClient.WriteMessage(websocket.BinaryMessage, fileData); err != nil {
					log.Printf("Failed to send WAV file: %v", err)
					// 연결 재시도
					if err := connectToServer(); err != nil {
						log.Printf("Failed to reconnect: %v", err)
					}
				} else {
					log.Printf("Successfully sent WAV file (%d bytes)", len(fileData))
				}

				audioBuffer.reset()
			} else {
				log.Printf("No audio data to process at %s", time.Now().Format("20060102_150405"))
			}

		default:
			// 웹소켓 메시지 수신
			messageType, message, err := conn.ReadMessage()
			if err != nil {
				log.Printf("Error reading message: %v", err)
				return
			}

			switch messageType {
			case websocket.TextMessage:
				// 텍스트 메시지 처리 (ping/pong)
				if string(message) == "ping" {
					if err := conn.WriteMessage(websocket.TextMessage, []byte("pong")); err != nil {
						log.Printf("Failed to send pong: %v", err)
						return
					}
				}

			case websocket.BinaryMessage:
				// 오디오 데이터 처리
				audioBuffer.append(message)

				// 현재 버퍼 크기 로깅
				log.Printf("Received audio data. Current buffer size: %d bytes", len(audioBuffer.getBuffer()))

				// 클라이언트에게 응답 전송
				if err := conn.WriteMessage(websocket.TextMessage, []byte("received")); err != nil {
					log.Printf("Failed to send response: %v", err)
					return
				}
			}
		}
	}
}

// WebSocket 클라이언트 연결 종료
func closeWSClient() {
	wsClientLock.Lock()
	defer wsClientLock.Unlock()

	if wsClient != nil {
		wsClient.Close()
		wsClient = nil
	}
}

func main() {
	// 프로그램 종료 시 정리
	defer closeWSClient()

	// 웹소켓 엔드포인트 설정
	http.HandleFunc("/ws", handleWebSocket)

	// 서버 시작
	port := ":6000"
	log.Printf("Starting server on %s", port)
	if err := http.ListenAndServe(port, nil); err != nil {
		log.Fatal("Failed to start server:", err)
	}
}
