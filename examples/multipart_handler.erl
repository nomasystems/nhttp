-module(multipart_handler).
-behaviour(nhttp_handler).

-moduledoc """
Streaming `multipart/form-data` upload example with `nhttp_req_multipart`.

`handle_request/2` makes a reader from the request headers and returns
`{accept_body, _, _}`. Each `{data, Chunk}` event goes through
`nhttp_req_multipart:feed/2`, so the handler takes one chunk at a time and
the connection keeps its backpressure. Each file part streams to its own
file under `/tmp`. The name of the file never comes from the client. The name
is random, and the file opens with `exclusive`, so an existing file is
never written. The open file closes on `{fin, _}`, on a decode error, and on
`{abort, _}`. A part with bad headers gets a 400, and a file error gets a
500. A failed or aborted upload deletes its files.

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
    | {file, binary(), file:io_device(), file:filename_all(), non_neg_integer()}.

-type stored() ::
    {field, binary(), binary()} | {file, binary(), file:filename_all(), non_neg_integer()}.

-type body_state() :: #{
    reader := nhttp_req_multipart:reader(),
    part := part(),
    stored := [stored()]
}.

-type state() :: #{multipart := nhttp_req_multipart:opts()}.

-type upload_error() ::
    {part, nhttp_form_data:part_error()} | {file, file:posix() | badarg | terminated}.

-define(NAME_OCTETS, 16).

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
            case apply_events(Events, Body#{reader := Reader1}) of
                {ok, Body1} ->
                    next(Event, Body1, State);
                {error, Reason, Body1} ->
                    ok = discard(Body1),
                    {reply, upload_error_response(Reason), State}
            end;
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

-spec apply_events([nhttp_req_multipart:event()], body_state()) ->
    {ok, body_state()} | {error, upload_error(), body_state()}.
apply_events([], Body) ->
    {ok, Body};
apply_events([Event | Events], Body) ->
    case apply_event(Event, Body) of
        {ok, Body1} -> apply_events(Events, Body1);
        {error, _Reason, _Body1} = Error -> Error
    end.

-spec apply_event(nhttp_req_multipart:event(), body_state()) ->
    {ok, body_state()} | {error, upload_error(), body_state()}.
apply_event({headers, Headers}, Body) ->
    case nhttp_form_data:part(Headers) of
        {ok, Info} -> open_part(Info, Body);
        {error, Reason} -> {error, {part, Reason}, Body}
    end;
apply_event({body, Bin}, #{part := {field, Name, Acc}} = Body) ->
    {ok, Body#{part := {field, Name, [Acc, binary:copy(Bin)]}}};
apply_event({body, Bin}, #{part := {file, Name, Fd, Path, Size}} = Body) ->
    case file:write(Fd, Bin) of
        ok -> {ok, Body#{part := {file, Name, Fd, Path, Size + byte_size(Bin)}}};
        {error, Reason} -> {error, {file, Reason}, Body}
    end;
apply_event(end_of_part, #{part := {field, Name, Acc}, stored := Stored} = Body) ->
    {ok, Body#{part := none, stored := [{field, Name, iolist_to_binary(Acc)} | Stored]}};
apply_event(end_of_part, #{part := {file, Name, Fd, Path, Size}, stored := Stored} = Body) ->
    Body1 = Body#{part := none, stored := [{file, Name, Path, Size} | Stored]},
    case file:close(Fd) of
        ok -> {ok, Body1};
        {error, Reason} -> {error, {file, Reason}, Body1}
    end;
apply_event(done, Body) ->
    {ok, Body}.

-spec open_part(nhttp_form_data:part_info(), body_state()) ->
    {ok, body_state()} | {error, upload_error(), body_state()}.
open_part(#{name := Name, filename := _ClientName}, Body) ->
    Path = filename:join(<<"/tmp">>, <<"nhttp-multipart-", (random_name())/binary, ".bin">>),
    case file:open(Path, [write, exclusive, raw, binary]) of
        {ok, Fd} -> {ok, Body#{part := {file, Name, Fd, Path, 0}}};
        {error, Reason} -> {error, {file, Reason}, Body}
    end;
open_part(#{name := Name}, Body) ->
    {ok, Body#{part := {field, Name, []}}}.

-spec random_name() -> binary().
random_name() ->
    binary:encode_hex(crypto:strong_rand_bytes(?NAME_OCTETS), lowercase).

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
    ok = cleaned(file:close(Fd)),
    cleaned(file:delete(Path)).

-spec delete_stored(stored()) -> ok.
delete_stored({field, _Name, _Value}) ->
    ok;
delete_stored({file, _Name, Path, _Size}) ->
    cleaned(file:delete(Path)).

-spec cleaned(ok | {error, file:posix() | badarg | terminated}) -> ok.
cleaned(ok) ->
    ok;
cleaned({error, Reason}) ->
    logger:warning(#{what => multipart_cleanup_failed, reason => Reason}).

-spec summary([stored()]) -> iodata().
summary(Stored) ->
    [line(S) || S <- Stored].

-spec line(stored()) -> iodata().
line({field, Name, Value}) ->
    [Name, <<" = ">>, integer_to_binary(byte_size(Value)), <<" bytes\n">>];
line({file, Name, Path, Size}) ->
    [Name, <<" -> ">>, Path, <<" (">>, integer_to_binary(Size), <<" bytes)\n">>].

-spec upload_error_response(upload_error()) -> nhttp:response().
upload_error_response({part, _Reason}) ->
    nhttp_resp:bad_request();
upload_error_response({file, _Reason}) ->
    nhttp_resp:internal_error().

-spec error_response(nhttp_req_multipart:error()) -> nhttp:response().
error_response(Error) ->
    case nhttp_req_multipart:status(Error) of
        none -> nhttp_resp:bad_request();
        Status -> nhttp_resp:new(Status)
    end.
