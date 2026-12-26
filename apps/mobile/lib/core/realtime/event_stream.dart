import 'dart:async';
import 'dart:convert';

import 'package:web_socket_channel/web_socket_channel.dart';

import '../../protocol/agent_event.dart';
import '../config.dart';
import '../network/api_client.dart';
import 'ws_connector.dart';

/// Realtime event stream client for a single session.
///
/// On connect:
///   1. Fetches existing events via REST (so the timeline isn't empty while
///      the WS handshake completes).
///   2. Opens a WebSocket to `/v1/sessions/:sessionId/stream` (sending
///      `Authorization: Bearer <token>` on IO platforms when configured).
///   3. Waits for the WS handshake (`channel.ready`) before emitting
///      [SessionEventStreamState.connected].
///   4. Parses `stream_open`, `history`, `event`, and `decision_response`
///      frames.
///   5. Deduplicates events by `eventId` and emits a single sorted stream.
///
/// Reconnect:
///   - On socket close or handshake failure, retries with exponential backoff
///     starting at [reconnectDelay] up to 30 seconds.
///   - On reconnect, re-fetches REST events to fill any gaps before opening
///     the new WebSocket.
class SessionEventStream {
  SessionEventStream({
    required String sessionId,
    Duration? reconnectDelay,
    ApiClient? apiClient,
    WebSocketChannel Function(Uri uri, {Map<String, dynamic>? headers})?
        wsConnector,
  })  : _sessionId = sessionId,
        _reconnectDelay = reconnectDelay ?? const Duration(seconds: 3),
        _apiClient = apiClient ?? ApiClient(),
        _wsConnector = wsConnector ?? connectWebSocket;

  static const Duration _maxReconnectDelay = Duration(seconds: 30);

  final String _sessionId;
  final Duration _reconnectDelay;
  final ApiClient _apiClient;
  final WebSocketChannel Function(Uri uri, {Map<String, dynamic>? headers})
      _wsConnector;

  WebSocketChannel? _channel;
  StreamSubscription<dynamic>? _subscription;
  StreamController<List<AgentEvent>>? _eventsController;
  StreamController<DecisionResponse>? _decisionResponsesController;
  StreamController<SessionEventStreamState>? _stateController;
  Timer? _reconnectTimer;
  bool _disposed = false;
  bool _connecting = false;
  bool _initialRestFetchDone = false;
  int _reconnectAttempts = 0;
  final Map<String, AgentEvent> _eventsById = {};

  /// Live stream of the full event list (sorted by sequence). Emits a new
  /// list every time an event is added.
  Stream<List<AgentEvent>> get events {
    _eventsController ??= StreamController<List<AgentEvent>>(onListen: _start);
    return _eventsController!.stream;
  }

  /// Live stream of recorded decision responses for this session.
  Stream<DecisionResponse> get decisionResponses {
    _decisionResponsesController ??=
        StreamController<DecisionResponse>.broadcast();
    return _decisionResponsesController!.stream;
  }

  /// Stream of connection state changes.
  Stream<SessionEventStreamState> get state {
    _stateController ??= StreamController<SessionEventStreamState>.broadcast();
    return _stateController!.stream;
  }

  void _start() {
    _initialRestFetchDone = false;
    _reconnectAttempts = 0;
    unawaited(_connect());
  }

  Future<void> _connect() async {
    if (_disposed || _connecting) return;
    _connecting = true;
    _emitState(SessionEventStreamState.connecting);

    try {
      // Tear down any previous socket/subscription before reconnecting.
      await _closeCurrentChannel();
      if (_disposed) return;

      // 1. REST backfill on initial connect and on reconnects (or if an
      //    earlier fetch failed) so no events are missed across disconnects.
      if (!_initialRestFetchDone || _reconnectAttempts > 0) {
        try {
          final events = await _apiClient.getSessionEvents(_sessionId);
          if (_disposed) return;
          _mergeEvents(events);
          _initialRestFetchDone = true;
        } catch (_) {
          // REST failed — continue so WS can still deliver events.
        }
      }

      if (_disposed) return;

      // 2. Open WebSocket with optional Bearer auth header (IO platforms).
      const base = AppConfig.apiBaseUrl;
      final wsBase = base.replaceFirst(RegExp(r'^http'), 'ws');
      final encodedSessionId = Uri.encodeComponent(_sessionId);
      final uri = Uri.parse('$wsBase/v1/sessions/$encodedSessionId/stream');
      final headers = AppConfig.apiToken.isNotEmpty
          ? <String, dynamic>{
              'Authorization': 'Bearer ${AppConfig.apiToken}',
            }
          : null;

      final channel = _wsConnector(uri, headers: headers);
      _channel = channel;

      // Wait for handshake completion before reporting connected.
      await channel.ready;
      if (_disposed || !identical(_channel, channel)) {
        await channel.sink.close();
        return;
      }

      _reconnectAttempts = 0;
      _emitState(SessionEventStreamState.connected);

      _subscription = channel.stream.listen(
        (dynamic data) {
          if (_disposed || !identical(_channel, channel)) return;
          _handleFrame(data);
        },
        onError: (Object error) {
          if (_disposed || !identical(_channel, channel)) return;
          _emitState(SessionEventStreamState.reconnecting);
          _scheduleReconnect();
        },
        onDone: () {
          if (_disposed || !identical(_channel, channel)) return;
          _emitState(SessionEventStreamState.reconnecting);
          _scheduleReconnect();
        },
      );
    } catch (_) {
      if (_disposed) return;
      _emitState(SessionEventStreamState.reconnecting);
      _scheduleReconnect();
    } finally {
      _connecting = false;
    }
  }

  void _handleFrame(dynamic data) {
    if (data is! String) return;
    try {
      final frame = jsonDecode(data) as Map<String, dynamic>;
      final type = frame['type'] as String?;
      if (type == 'event') {
        final eventJson = frame['event'] as Map<String, dynamic>;
        _mergeEvent(AgentEvent.fromJson(eventJson));
      } else if (type == 'history') {
        final events = frame['events'] as List<dynamic>;
        _mergeEvents(
          events
              .map((dynamic e) => AgentEvent.fromJson(e as Map<String, dynamic>))
              .toList(),
        );
      } else if (type == 'decision_response') {
        final responseJson = frame['response'] as Map<String, dynamic>?;
        if (responseJson != null) {
          _emitDecisionResponse(DecisionResponse.fromJson(responseJson));
        }
      }
      // stream_open is intentionally ignored — state is tracked separately.
    } catch (_) {
      // Malformed frame; ignore.
    }
  }

  Future<void> _closeCurrentChannel() async {
    final sub = _subscription;
    _subscription = null;
    if (sub != null) {
      await sub.cancel();
    }
    final ch = _channel;
    _channel = null;
    if (ch != null) {
      try {
        await ch.sink.close();
      } catch (_) {
        // Ignore close errors during teardown.
      }
    }
  }

  void _scheduleReconnect() {
    _reconnectTimer?.cancel();
    if (_disposed) return;
    final multiplier = 1 << _reconnectAttempts.clamp(0, 10);
    final rawMs = _reconnectDelay.inMilliseconds * multiplier;
    final cappedMs = rawMs > _maxReconnectDelay.inMilliseconds
        ? _maxReconnectDelay.inMilliseconds
        : rawMs;
    _reconnectAttempts += 1;
    _reconnectTimer = Timer(Duration(milliseconds: cappedMs), () {
      unawaited(_connect());
    });
  }

  void _mergeEvents(List<AgentEvent> events) {
    bool changed = false;
    for (final e in events) {
      if (!_eventsById.containsKey(e.eventId)) {
        _eventsById[e.eventId] = e;
        changed = true;
      }
    }
    if (changed) _emitEvents();
  }

  void _mergeEvent(AgentEvent event) {
    if (_eventsById.containsKey(event.eventId)) return;
    _eventsById[event.eventId] = event;
    _emitEvents();
  }

  void _emitEvents() {
    final controller = _eventsController;
    if (_disposed || controller == null || controller.isClosed) return;
    final list = _eventsById.values.toList()
      ..sort((a, b) => a.sequence.compareTo(b.sequence));
    controller.add(list);
  }

  void _emitDecisionResponse(DecisionResponse response) {
    final controller = _decisionResponsesController;
    if (_disposed || controller == null || controller.isClosed) return;
    controller.add(response);
  }

  void _emitState(SessionEventStreamState s) {
    final controller = _stateController;
    if (_disposed || controller == null || controller.isClosed) return;
    controller.add(s);
  }

  void dispose() {
    _disposed = true;
    _reconnectTimer?.cancel();
    _reconnectTimer = null;
    final sub = _subscription;
    _subscription = null;
    if (sub != null) {
      unawaited(sub.cancel());
    }
    final ch = _channel;
    _channel = null;
    if (ch != null) {
      unawaited(ch.sink.close());
    }
    unawaited(_eventsController?.close());
    unawaited(_decisionResponsesController?.close());
    unawaited(_stateController?.close());
  }
}

enum SessionEventStreamState {
  connecting,
  connected,
  reconnecting,
}
