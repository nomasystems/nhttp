-module(multipart_handler).
-behaviour(nhttp_handler).

-moduledoc """
Streaming `multipart/form-data` upload example with `nhttp_req_multipart`.

`handle_request/2` makes a reader from the request headers and returns
`{accept_body, _, _}`. Each `{data, Chunk}` event goes through
`nhttp_req_multipart:feed/2`, so the handler takes one chunk at a time and
the connection keeps its backpressure. Each file part streams to its own
file under `/tmp`. The name of the file never comes from the client. The
open file closes on `{fin, _}`, on a decode error, and on `{abort, _}`. A
failed or aborted upload deletes its files.

A field without a file name is kept in memory. The decoder limits
(`max_parts`, `max_header_size`, `max_headers_count`) and `max_body_size`
of the listener bound what a client can send.

## Usage

```erlang
{ok, _} = nhttp:start_link(#{port => 8080, handler => multipart_handler}).
```

Then:

```bash
curl -F title=report -F file=@somefile.bin http://localhost:8080/upload
```
""".

-export([init/1, handle_request/2, handle_request_body/3]).

-type part() ::
    none
    | {field, binary(), iodata()}
    | {file, binary(), file:io_device(), file:filename(), non_neg_integer()}.

-type stored() ::
    {field, binary(), binary()} | {file, binary(), file:filename(), non_neg_integer()}.

-type body_state() :: #{
    reader := nhttp_req_multipart:reader(),
    part := part(),
    stored := [stored()]
}.

-type state() :: #{multipart := nhttp_req_multipart:opts()}.

-spec init(term()) -> {ok, state()}.
init(_Args) ->
    {ok, Opts} = nhttp_req_multipart:opts(#{max_parts => 16}),
    {ok, #{multipart => Opts}}.

-spec handle_request(nhttp:request(), state()) ->
    {accept_body, body_state(), state()} | {reply, nhttp:response(), state()}.
handle_request(#{method := post, path := <<"/upload">>} = Req, #{multipart := Opts} = State) ->
    case nhttp_req_multipart:new(Req, Opts) of
        {ok, Reader} -> {accept_body, #{reader => Reader, part => none, stored => []}, State};
        {error, Error} -> {reply, error_response(Error), State}
    end;
handle_request(_Req, State) ->
    {reply, nhttp_resp:not_found(), State}.

-spec handle_request_body(nhttp_handler:body_event(), body_state(), state()) ->
    {accept_body, body_state(), state()}
    | {reply, nhttp:response(), state()}
    | {abort, term(), state()}.
handle_request_body(Event, #{reader := Reader} = Body, State) ->
    case nhttp_req_multipart:feed(Event, Reader) of
        {ok, Events, Reader1} ->
            Body1 = lists:foldl(fun apply_event/2, Body#{reader := Reader1}, Events),
            next(Event, Body1, State);
        {error, {aborted, Reason}} ->
            ok = discard(Body),
            {abort, Reason, State};
        {error, Error} ->
            ok = discard(Body),
            {reply, error_response(Error), State}
    end.

-spec next(nhttp_handler:body_event(), body_state(), state()) ->
    {accept_body, body_state(), state()} | {reply, nhttp:response(), state()}.
next({data, _Chunk}, Body, State) ->
    {accept_body, Body, State};
next({fin, _Trailers}, #{stored := Stored}, State) ->
    {reply, nhttp_resp:ok(summary(lists:reverse(Stored))), State}.

-spec apply_event(nhttp_req_multipart:event(), body_state()) -> body_state().
apply_event({headers, Headers}, Body) ->
    {ok, Info} = nhttp_form_data:part(Headers),
    Body#{part := open_part(Info)};
apply_event({body, Bin}, #{part := {field, Name, Acc}} = Body) ->
    Body#{part := {field, Name, [Acc, binary:copy(Bin)]}};
apply_event({body, Bin}, #{part := {file, Name, Fd, Path, Size}} = Body) ->
    ok = file:write(Fd, Bin),
    Body#{part := {file, Name, Fd, Path, Size + byte_size(Bin)}};
apply_event(end_of_part, #{part := {field, Name, Acc}, stored := Stored} = Body) ->
    Body#{part := none, stored := [{field, Name, iolist_to_binary(Acc)} | Stored]};
apply_event(end_of_part, #{part := {file, Name, Fd, Path, Size}, stored := Stored} = Body) ->
    ok = file:close(Fd),
    Body#{part := none, stored := [{file, Name, Path, Size} | Stored]};
apply_event(done, Body) ->
    Body.

-spec open_part(nhttp_form_data:part_info()) -> part().
open_part(#{name := Name, filename := _ClientName}) ->
    Unique = integer_to_list(erlang:unique_integer([positive, monotonic])),
    Path = filename:join("/tmp", "nhttp-multipart-" ++ Unique ++ ".bin"),
    {ok, Fd} = file:open(Path, [write, raw, binary]),
    {file, Name, Fd, Path, 0};
open_part(#{name := Name}) ->
    {field, Name, []}.

-spec discard(body_state()) -> ok.
discard(#{part := Part, stored := Stored}) ->
    ok = close_part(Part),
    lists:foreach(fun delete_stored/1, Stored).

-spec close_part(part()) -> ok.
close_part(none) ->
    ok;
close_part({field, _Name, _Acc}) ->
    ok;
close_part({file, _Name, Fd, Path, _Size}) ->
    ok = file:close(Fd),
    ok = file:delete(Path).

-spec delete_stored(stored()) -> ok.
delete_stored({field, _Name, _Value}) ->
    ok;
delete_stored({file, _Name, Path, _Size}) ->
    ok = file:delete(Path).

-spec summary([stored()]) -> iodata().
summary(Stored) ->
    [line(S) || S <- Stored].

-spec line(stored()) -> iodata().
line({field, Name, Value}) ->
    [Name, <<" = ">>, integer_to_binary(byte_size(Value)), <<" bytes\n">>];
line({file, Name, Path, Size}) ->
    [Name, <<" -> ">>, Path, <<" (">>, integer_to_binary(Size), <<" bytes)\n">>].

-spec error_response(nhttp_req_multipart:error()) -> nhttp:response().
error_response(Error) ->
    case nhttp_req_multipart:status(Error) of
        none -> nhttp_resp:bad_request();
        Status -> nhttp_resp:new(Status)
    end.
