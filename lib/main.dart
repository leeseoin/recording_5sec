import 'dart:async';
// import 'dart:io';
import 'dart:typed_data';
import 'package:flutter/material.dart';
import 'package:record/record.dart';
import 'package:permission_handler/permission_handler.dart';
import 'package:web_socket_channel/web_socket_channel.dart';
import 'package:web_socket_channel/status.dart' as status;
import 'package:logger/logger.dart';

final logger = Logger();

// 로그 색상 참고
// logger.d("Debug log");     // 개발용 상세 로그 (회색)
// logger.i("Info log");      // 정보성 로그 (초록색)
// logger.w("Warning log");   // 경고 로그 (노란색)
// logger.e("Error log");     // 오류 로그 (빨간색)

void main() {
  runApp(const MyApp());
  
}

class MyApp extends StatelessWidget {
  const MyApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: '실시간 오디오 스트리밍',
      theme: ThemeData(
        colorScheme: ColorScheme.fromSeed(seedColor: Colors.blue),
        useMaterial3: true,
      ),
      home: const AudioStreamPage(),
    );
  }
}

class AudioStreamPage extends StatefulWidget {
  const AudioStreamPage({super.key});

  @override
  State<AudioStreamPage> createState() => _AudioStreamPageState();
}

class _AudioStreamPageState extends State<AudioStreamPage> {
  bool _isRecording = false;
  bool _isConnected = false;
  String _status = '준비됨';
  final _audioRecorder = AudioRecorder();
  WebSocketChannel? _channel;
  StreamSubscription? _audioSubscription;
  Timer? _reconnectTimer;
  Timer? _pingTimer;
  Timer? _bufferTimer;
  List<int> _audioBuffer = [];
  static const int _bufferDuration = 5; // 5초
  static const Duration _reconnectDelay = Duration(seconds: 3);
  static const Duration _pingInterval = Duration(seconds: 30);

  // 서버 주소 가져오기
  String get _serverUrl {
    // 실제 디바이스에서는 호스트 컴퓨터의 IP 주소를 사용
    return 'ws://192.168.0.101:6000/ws';
  }

  @override
  void initState() {
    super.initState();
    _checkPermission();
  }

  @override
  void dispose() {
    _stopRecording();
    _audioRecorder.dispose();
    _reconnectTimer?.cancel();
    _pingTimer?.cancel();
    _bufferTimer?.cancel();
    super.dispose();
  }

  void _startBufferTimer() {
    _bufferTimer?.cancel();
    _bufferTimer = Timer.periodic(Duration(seconds: _bufferDuration), (timer) {
      if (_audioBuffer.isNotEmpty && _channel != null && _isConnected) {
        try {
          // 버퍼에 있는 데이터를 Uint8List로 변환하여 전송
          final dataToSend = Uint8List.fromList(_audioBuffer);
          _channel!.sink.add(dataToSend);
          // 버퍼 비우기
          _audioBuffer.clear();
        } catch (e) {
          logger.e('버퍼 데이터 전송 실패: $e');
        }
      }
    });
  }

  Future<void> _checkPermission() async {
    final status = await Permission.microphone.status;
    if (status.isDenied) {
      await Permission.microphone.request();
    }
  }

  Future<void> _connectWebSocket() async {
    try {
      logger.w('서버 연결 시도: $_serverUrl');  // 디버깅용 로그
      _channel = WebSocketChannel.connect(
        Uri.parse(_serverUrl),
      );

      // 연결 성공 시 ping 타이머 시작
      _startPingTimer();

      // 서버로부터 응답 수신
      _channel?.stream.listen(
        (response) {
          logger.w('서버 응답: $response');  // 디버깅용 로그
          setState(() {
            if (response == 'pong') {
              // ping에 대한 응답은 상태 메시지에 표시하지 않음
              return;
            }
            _status = '서버 응답: $response';
          });
        },
        onError: (error) {
          logger.e('웹소켓 오류: $error');  // 디버깅용 로그
          setState(() {
            _status = '웹소켓 오류: $error';
            _isConnected = false;
          });
          _startReconnectTimer();
        },
        onDone: () {
          logger.i('웹소켓 연결 종료');  // 디버깅용 로그
          // 정상적인 종료가 아닌 경우에만 재연결 시도
          if (_isRecording) {
            setState(() {
              _status = '웹소켓 연결 종료';
              _isConnected = false;
            });
            _startReconnectTimer();
          }
        },
        cancelOnError: true,
      );

      setState(() {
        _isConnected = true;
        _status = '서버 연결됨';
      });
    } catch (e) {
      logger.i('서버 연결 실패: $e');  // 디버깅용 로그
      setState(() {
        _status = '서버 연결 실패: $e';
        _isConnected = false;
      });
      _startReconnectTimer();
    }
  }

  void _startPingTimer() {
    _pingTimer?.cancel();
    _pingTimer = Timer.periodic(_pingInterval, (timer) {
      if (_channel != null && _isConnected) {
        try {
          _channel!.sink.add('ping');
        } catch (e) {
          logger.e('Ping 전송 실패: $e');
        }
      }
    });
  }

  void _startReconnectTimer() {
    _reconnectTimer?.cancel();
    _reconnectTimer = Timer.periodic(_reconnectDelay, (timer) {
      if (!_isConnected && _isRecording) {
        _connectWebSocket();
      } else {
        timer.cancel();
      }
    });
  }

  void _closeWebSocket() {
    _pingTimer?.cancel();
    _reconnectTimer?.cancel();
    _channel?.sink.close(status.goingAway);
    _channel = null;
    setState(() {
      _isConnected = false;
    });
  }

  Future<void> _startRecording() async {
    try {
      // 웹소켓 연결
      await _connectWebSocket();

      // 오디오 스트림 설정 (16kHz, mono, 16-bit PCM)
      // 오디오 설정
      // 휴대폰 os의 의존을 최대한 줄이기 위함.
      final stream = await _audioRecorder.startStream(
        const RecordConfig(
          encoder: AudioEncoder.pcm16bits,  // PCM 16비트 사용
          sampleRate: 16000,                // 샘플레이트는 16000Hz로 설정
          numChannels: 1,                   // 1: mono, 2: stereo
          device: null,                     // 기본 녹음 장치 사용
          echoCancel: false,                // 에코 제거 비활성화
          noiseSuppress: false,             // 노이즈 억제 비활성화
          autoGain: false,                  // 자동 이득 조절 비활성화
        ),
      );

      // 버퍼 타이머 시작
      _startBufferTimer();

      // 오디오 스트리밍 시작
      _audioSubscription = stream.listen(
        (data) {
          if (_isRecording) {
            // PCM 데이터를 버퍼에 추가
            _audioBuffer.addAll(data);
          }
        },
        onError: (error) {
          logger.e('오디오 오류: $error');  // 디버깅용 로그
          setState(() {
            _status = '오디오 오류: $error';
            _isRecording = false;
          });
          _stopRecording();
        },
      );

      setState(() {
        _isRecording = true;
        _status = '녹음 중...';
      });
    } catch (e) {
      logger.e('녹음 시작 실패: $e');  // 디버깅용 로그
      setState(() {
        _status = '오류 발생: $e';
      });
      _stopRecording();
    }
  }

  Future<void> _stopRecording() async {
    _audioSubscription?.cancel();
    _bufferTimer?.cancel();
    await _audioRecorder.stop();
    _closeWebSocket();
    
    // 버퍼 비우기
    _audioBuffer.clear();
    
    setState(() {
      _isRecording = false;
      _status = '준비됨';
    });
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(
        backgroundColor: Theme.of(context).colorScheme.inversePrimary,
        title: const Text('실시간 오디오 스트리밍'),
      ),
      body: Center(
        child: Column(
          mainAxisAlignment: MainAxisAlignment.center,
          children: [
            Icon(
              _isRecording ? Icons.mic : Icons.mic_none,
              size: 64,
              color: _isRecording ? Colors.red : Colors.grey,
            ),
            const SizedBox(height: 20),
            Text(
              _status,
              style: Theme.of(context).textTheme.titleLarge,
              textAlign: TextAlign.center,
            ),
            const SizedBox(height: 20),
            Row(
              mainAxisAlignment: MainAxisAlignment.center,
              children: [
                Container(
                  width: 12,
                  height: 12,
                  decoration: BoxDecoration(
                    shape: BoxShape.circle,
                    color: _isConnected ? Colors.green : Colors.red,
                  ),
                ),
                const SizedBox(width: 8),
                Text(
                  _isConnected ? '서버 연결됨' : '서버 연결 안됨',
                  style: Theme.of(context).textTheme.bodyLarge,
                ),
              ],
            ),
            const SizedBox(height: 20),
            // 현재 서버 주소 표시
            Text(
              '서버 주소: $_serverUrl',
              style: Theme.of(context).textTheme.bodySmall,
            ),
          ],
        ),
      ),
      floatingActionButton: FloatingActionButton(
        onPressed: _isRecording ? _stopRecording : _startRecording,
        tooltip: _isRecording ? '녹음 중지' : '녹음 시작',
        child: Icon(_isRecording ? Icons.stop : Icons.play_arrow),
      ),
    );
  }
}