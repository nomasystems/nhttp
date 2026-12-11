-module(nhttp_sse).

-moduledoc """
Server-Sent Events (SSE) helpers for nhttp.

The encoders write the event stream format of the WHATWG HTML standard,
section "Server-sent events". Each function returns one or more lines.
A blank line ends an event, and the client then dispatches it. `data/1`,
`event/1` and `event/2` write that blank line. Write `id/1` before the
`data/1` or `event/2` of its event.

`data/1` and `comment/1` split the value at CRLF, CR and LF, and write one
line for each part. `event/2` and `id/1` write one line, and return an
error for a value that the format cannot carry.

## Example Usage

```erlang
handle_request(#{path := <<"/events">>}, State) ->
    Producer = fun(SendChunk) -> loop(SendChunk, 0) end,
    Spec = nhttp_stream:producer(200, nhttp_sse:headers(), Producer),
    {stream, Spec, State}.

loop(SendChunk, N) ->
    maybe
        {ok, Id} ?= nhttp_sse:id(integer_to_binary(N)),
        {ok, Event} ?= nhttp_sse:event(<<"update">>, <<"new data arrived">>),
        ok ?= SendChunk([Id, Event]),
        loop(SendChunk, N + 1)
    end.
```

A comment line keeps an idle stream open through proxies. It does not
dispatch an event:

```erlang
SendChunk(nhttp_sse:comment(<<"keepalive">>)).
```
""".

%%%-----------------------------------------------------------------------------
%% API
%%%-----------------------------------------------------------------------------
-export([
    comment/1,
    data/1,
    event/1,
    event/2,
    headers/0,
    headers/1,
    id/1,
    retry/1
]).

%%%-----------------------------------------------------------------------------
%% TYPES
%%%-----------------------------------------------------------------------------
-export_type([error/0]).

-type error() :: invalid_event_type | invalid_id.

%%%-----------------------------------------------------------------------------
%% MACROS
%%%-----------------------------------------------------------------------------
-define(LINE_BREAKS, [<<"\r\n">>, <<"\r">>, <<"\n">>]).
-define(LINE_BREAKS_KEY, '$nhttp_sse_line_breaks').

%%%-----------------------------------------------------------------------------
%% API
%%%-----------------------------------------------------------------------------
-doc """
Encode a comment. Each line of `Text` becomes a line `: <line>`.

A comment does not end an event. `comment(<<"keepalive">>)` gives
`<<": keepalive\n">>`.
""".
-spec comment(iodata()) -> iolist().
comment(Text) ->
    prefix_lines(<<": ">>, Text).

-doc """
Encode a data field and end the event.

Each line of `Data` becomes a line `data: <line>`. CRLF, CR and LF each
end a line. The client joins the lines with LF.
""".
-spec data(iodata()) -> iolist().
data(Data) ->
    [prefix_lines(<<"data: ">>, Data), <<"\n">>].

-doc "Encode an event of the default type `message`. Same as `data/1`.".
-spec event(iodata()) -> iolist().
event(Data) ->
    data(Data).

-doc """
Encode an event of type `EventType`, with `Data` encoded as in `data/1`.

A CR or LF in `EventType` gives `{error, invalid_event_type}`.
""".
-spec event(iodata(), iodata()) -> {ok, iolist()} | {error, invalid_event_type}.
event(EventType, Data) ->
    Type = iolist_to_binary(EventType),
    case has_line_break(Type) of
        false -> {ok, [<<"event: ">>, Type, <<"\n">>, data(Data)]};
        true -> {error, invalid_event_type}
    end.

-doc "Returns the required headers for an SSE response.".
-spec headers() -> [{binary(), binary()}].
headers() ->
    [
        {<<"content-type">>, <<"text/event-stream">>},
        {<<"cache-control">>, <<"no-cache">>}
    ].

-doc "Returns SSE headers merged with additional headers.".
-spec headers([{binary(), binary()}]) -> [{binary(), binary()}].
headers(Extra) ->
    headers() ++ Extra.

-doc """
Encode an event ID field. Write it before the `data/1` or `event/2` of
its event.

A CR, LF or NULL in `Id` gives `{error, invalid_id}`. The client ignores
an ID that contains NULL.
""".
-spec id(iodata()) -> {ok, iolist()} | {error, invalid_id}.
id(Id) ->
    Value = iolist_to_binary(Id),
    case has_line_break_or_null(Value) of
        false -> {ok, [<<"id: ">>, Value, <<"\n">>]};
        true -> {error, invalid_id}
    end.

-doc "Encode a retry field (reconnection time in milliseconds).".
-spec retry(non_neg_integer()) -> iolist().
retry(Ms) when is_integer(Ms), Ms >= 0 ->
    [<<"retry: ">>, integer_to_binary(Ms), <<"\n">>].

%%%-----------------------------------------------------------------------------
%% INTERNAL FUNCTIONS
%%%-----------------------------------------------------------------------------
-spec has_line_break(binary()) -> boolean().
has_line_break(<<C, _/binary>>) when C =:= $\r; C =:= $\n -> true;
has_line_break(<<_, Rest/binary>>) -> has_line_break(Rest);
has_line_break(<<>>) -> false.

-spec has_line_break_or_null(binary()) -> boolean().
has_line_break_or_null(<<C, _/binary>>) when C =:= $\r; C =:= $\n; C =:= $\0 -> true;
has_line_break_or_null(<<_, Rest/binary>>) -> has_line_break_or_null(Rest);
has_line_break_or_null(<<>>) -> false.

-spec line_breaks() -> binary:cp().
line_breaks() ->
    case persistent_term:get(?LINE_BREAKS_KEY, undefined) of
        undefined ->
            Pattern = binary:compile_pattern(?LINE_BREAKS),
            ok = persistent_term:put(?LINE_BREAKS_KEY, Pattern),
            Pattern;
        Pattern ->
            Pattern
    end.

-spec prefix_lines(binary(), iodata()) -> iolist().
prefix_lines(Prefix, Text) ->
    Lines = binary:split(iolist_to_binary(Text), line_breaks(), [global]),
    [[Prefix, Line, <<"\n">>] || Line <- Lines].
