-module(nhttp_req_multipart).

-moduledoc """
Read a `multipart/*` request body part by part.

The module turns the `t:nhttp_handler:body_event/0` values of a request into
the part events of `nhttp_multipart`. It holds no process and sends no
message. Each call to `feed/2` decodes one body event and returns the events
that it completes, so a handler acknowledges one chunk at a time and keeps the
backpressure of the connection.

## Limits

`opts/1` checks the limits once, at start-up. `new/2` takes only the result,
so a bad limit never reaches a request:

```erlang
{ok, MpOpts} = nhttp_req_multipart:opts(#{max_parts => 100}),
{ok, _} = nhttp:start_link(#{
    port => 8080,
    handler => my_handler,
    handler_args => #{multipart => MpOpts}
}).
```

The defaults are 8192 octets for each header block (`max_header_size`), 32
fields for each part (`max_headers_count`), and 1000 parts (`max_parts`).
`infinity` removes a limit. `max_body_size` of the listener bounds the
whole body in all cases.

## Push

```erlang
handle_request(Req, #{multipart := MpOpts} = State) ->
    case nhttp_req_multipart:new(Req, MpOpts) of
        {ok, Reader} -> {accept_body, Reader, State};
        {error, Error} -> {reply, nhttp_resp:new(nhttp_req_multipart:status(Error)), State}
    end.

handle_request_body({abort, Reason}, _Reader, State) ->
    {abort, Reason, State};
handle_request_body(Event, Reader, State) ->
    case nhttp_req_multipart:feed(Event, Reader) of
        {ok, Parts, Reader1} ->
            ok = store(Parts),
            next(Event, Reader1, State);
        {error, Error} ->
            {reply, nhttp_resp:new(nhttp_req_multipart:status(Error)), State}
    end.

next({data, _}, Reader, State) -> {accept_body, Reader, State};
next({fin, _}, _Reader, State) -> {reply, nhttp_resp:ok(<<"stored">>), State}.
```

A part gives `{headers, Headers}`, zero or more `{body, Octets}` and
`end_of_part`. The close-delimiter gives `done`. `nhttp_form_data:part/1`
reads the name, the file name and the content type of a part. A body is
valid only when `feed/2` returns `{ok, _, _}` for the `{fin, _}` event.

## Pull

On HTTP/2 a duplex producer calls `feed/2` on each result of its `RecvBody`
fun. See "Request body on HTTP/2" in `nhttp_stream`.

## Chunks that the caller holds

nhttp gives every request with a body as `body => streaming`. A caller that
collected the chunks itself calls `feed({data, Chunk}, Reader)` for each
chunk, then `feed({fin, []}, Reader)`. Each call returns the events of the
parts that the octets so far complete, so an incomplete body gives the
events of its complete parts.

## Errors

`status/1` gives the status for an error:

- `{unsupported_media_type, _}`: 415. The `Content-Type` field is absent,
  invalid, repeated, or not `multipart/*`.
- `{bad_request, _}`: 400. The boundary is absent or invalid, or the body
  breaks the grammar or a limit. A body that ends before the
  close-delimiter is `{bad_request, truncated}`.
- `{aborted, Reason}`: `none`. The stream is closed, so no response goes
  out.

After an error, the reader is not usable any more.

A `{body, _}` event or a header value above 64 octets is a sub-binary of
the data event, so it keeps the whole chunk alive. On HTTP/3 the data event
is a part of one QUIC read, so it keeps that read alive. A handler that
stores one calls `binary:copy/1` first.
""".

-include("nhttp_status_codes.hrl").

%%%-----------------------------------------------------------------------------
%% API EXPORTS
%%%-----------------------------------------------------------------------------
-export([
    feed/2,
    new/2,
    opts/1,
    status/1
]).

%%%-----------------------------------------------------------------------------
%% TYPE EXPORTS
%%%-----------------------------------------------------------------------------
-export_type([
    error/0,
    event/0,
    feed_error/0,
    new_error/0,
    opts/0,
    reader/0
]).

%%%-----------------------------------------------------------------------------
%% TYPES
%%%-----------------------------------------------------------------------------
-type event() :: nhttp_multipart:event().

-type new_error() ::
    {unsupported_media_type, nhttp_media_type:content_type_error() | not_multipart}
    | {bad_request, missing_boundary | invalid_boundary}.

-type feed_error() ::
    {bad_request, nhttp_multipart:decode_error()}
    | {aborted, nhttp_handler:abort_reason()}.

-type error() :: new_error() | feed_error().

%%%-----------------------------------------------------------------------------
%% MACROS
%%%-----------------------------------------------------------------------------
-define(DEFAULT_LIMITS, #{
    max_header_size => 8192,
    max_headers_count => 32,
    max_parts => 1000
}).

-define(CHECK_BOUNDARY, <<"nhttp-req-multipart">>).

%%%-----------------------------------------------------------------------------
%% RECORDS
%%%-----------------------------------------------------------------------------
-record(mp_opts, {
    limits :: nhttp_multipart:limits()
}).

-record(mp_reader, {
    decoder :: nhttp_multipart:decoder()
}).

-opaque opts() :: #mp_opts{}.

-opaque reader() :: #mp_reader{}.

%%%-----------------------------------------------------------------------------
%% API
%%%-----------------------------------------------------------------------------
-doc """
Decode one body event.

`{data, Bin}` gives the events that `Bin` completes. `{fin, _}` gives no
event, and checks that the body ended with the close-delimiter.
`{abort, Reason}` gives `{aborted, Reason}`.
""".
-spec feed(nhttp_handler:body_event(), reader()) ->
    {ok, [event()], reader()} | {error, feed_error()}.
feed({data, Bin}, #mp_reader{decoder = Decoder} = Reader) ->
    case nhttp_multipart:decode(Bin, Decoder) of
        {ok, Events, Decoder1} -> {ok, Events, Reader#mp_reader{decoder = Decoder1}};
        {error, Reason} -> {error, {bad_request, Reason}}
    end;
feed({fin, _Trailers}, #mp_reader{decoder = Decoder} = Reader) ->
    case nhttp_multipart:finish(Decoder) of
        ok -> {ok, [], Reader};
        {error, truncated} -> {error, {bad_request, truncated}}
    end;
feed({abort, Reason}, #mp_reader{}) ->
    {error, {aborted, Reason}}.

-doc """
Make a reader for the body of `Req`.

The `Content-Type` field must be one `multipart/*` media type with a valid
`boundary` parameter.
""".
-spec new(nhttp:request(), opts()) -> {ok, reader()} | {error, new_error()}.
new(Req, #mp_opts{limits = Limits}) ->
    Headers = nhttp_req:headers(Req),
    maybe
        ok ?= multipart(nhttp_media_type:content_type(Headers)),
        [Value] = [V || {<<"content-type">>, V} <- Headers],
        {ok, Boundary} ?= boundary(nhttp_multipart:boundary(Value)),
        {ok, Decoder} = nhttp_multipart:decoder(Boundary, Limits),
        {ok, #mp_reader{decoder = Decoder}}
    end.

-doc """
Check the limits and apply the defaults to every absent limit.

A key outside `t:nhttp_multipart:limits/0`, or a value that is not a
positive integer or `infinity`, is `{invalid_limit, Key}`.
""".
-spec opts(nhttp_multipart:limits()) -> {ok, opts()} | {error, {invalid_limit, term()}}.
opts(Limits) ->
    Merged = maps:merge(?DEFAULT_LIMITS, Limits),
    case nhttp_multipart:decoder(?CHECK_BOUNDARY, Merged) of
        {ok, _Decoder} -> {ok, #mp_opts{limits = Merged}};
        {error, {invalid_limit, _Key} = Error} -> {error, Error}
    end.

-doc "The response status for an error, or `none` when no response goes out.".
-spec status(error()) -> 400 | 415 | none.
status({unsupported_media_type, _Reason}) -> ?HTTP_UNSUPPORTED_MEDIA_TYPE;
status({bad_request, _Reason}) -> ?HTTP_BAD_REQUEST;
status({aborted, _Reason}) -> none.

%%%-----------------------------------------------------------------------------
%% INTERNAL FUNCTIONS
%%%-----------------------------------------------------------------------------
-spec boundary({ok, binary()} | {error, nhttp_multipart:boundary_error()}) ->
    {ok, binary()} | {error, {bad_request, missing_boundary | invalid_boundary}}.
boundary({ok, Boundary}) -> {ok, Boundary};
boundary({error, missing_boundary}) -> {error, {bad_request, missing_boundary}};
boundary({error, invalid_boundary}) -> {error, {bad_request, invalid_boundary}}.

-spec multipart(
    {ok, nhttp_media_type:media_type()} | {error, nhttp_media_type:content_type_error()}
) ->
    ok | {error, {unsupported_media_type, nhttp_media_type:content_type_error() | not_multipart}}.
multipart({ok, #{type := <<"multipart">>}}) -> ok;
multipart({ok, #{type := _Other}}) -> {error, {unsupported_media_type, not_multipart}};
multipart({error, Reason}) -> {error, {unsupported_media_type, Reason}}.
