-module(nhttp_req_multipart_SUITE).

-moduledoc """
`nhttp_req_multipart` over the body events of HTTP/1.1, HTTP/2 and HTTP/3.

The handler of this suite decodes each body event with `feed/2` and answers
with a summary of the parts: name, size and SHA-256 of each body. On the
`/held` path the handler holds each data event until the test sends
`release`, so the test can count the octets that the client sent beyond the
octets that the handler took.
""".

-behaviour(nhttp_handler).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("nquic/src/nquic_transport.hrl").

-export([
    all/0,
    groups/0,
    init_per_suite/1,
    end_per_suite/1,
    init_per_group/2,
    end_per_group/2,
    init_per_testcase/2,
    end_per_testcase/2
]).

-export([
    default_limits_are_finite/1,
    feed_abort_is_aborted/1,
    feed_caller_held_chunks/1,
    feed_empty_data_event/1,
    new_maps_content_type_errors/1,
    opts_rejects_invalid_limits/1,
    status_maps_each_error/1
]).

-export([
    bare_lf_is_400/1,
    duplex_producer_feeds_parts/1,
    form_with_file_part/1,
    h3_early_reply_stops_body/1,
    h3_large_reply_survives_stop_sending/1,
    held_events_bound_in_flight/1,
    missing_boundary_is_400/1,
    peer_reset_aborts/1,
    text_plain_is_415/1,
    too_many_parts_is_400/1,
    truncated_body_is_400/1
]).

-export([init/1, handle_request/2, handle_request_body/3]).

-define(PROBE, nhttp_req_multipart_probe).
-define(BOUNDARY, <<"nhttp-boundary-7c9e">>).
-define(CHUNK, 16384).
-define(FILE_SIZE, 4194304).
-define(DUPLEX_FILE_SIZE, 262144).
-define(LARGE_REPLY_SIZE, 2097152).
-define(H1_H2_MEMORY_BOUND, 262144).
-define(HELD_FILE_SIZE, 3145728).
-define(SMALL_MAX_PARTS, 2).
-define(DEFAULT_MAX_HEADER_SIZE, 8192).
-define(DEFAULT_MAX_HEADERS_COUNT, 32).
-define(H2_DEFAULT_WINDOW, 65535).
-define(H2_SETTINGS_INITIAL_WINDOW_SIZE, 4).
-define(H2_CANCEL, 8).
-define(H3_NO_ERROR, 16#0100).
-define(H3_REQUEST_CANCELLED, 16#010c).
-define(RECV_TIMEOUT, 10000).
-define(HOLD_TIMEOUT, 10000).
-define(PROBE_TIMEOUT, 10000).

%%%-----------------------------------------------------------------------------
%%% SUITE
%%%-----------------------------------------------------------------------------
all() ->
    [
        opts_rejects_invalid_limits,
        default_limits_are_finite,
        new_maps_content_type_errors,
        feed_caller_held_chunks,
        feed_empty_data_event,
        feed_abort_is_aborted,
        status_maps_each_error,
        {group, h1},
        {group, h2},
        {group, h3}
    ].

groups() ->
    [
        {h1, [], protocol_cases()},
        {h2, [], protocol_cases() ++ [duplex_producer_feeds_parts]},
        {h3, [],
            protocol_cases() ++ [h3_early_reply_stops_body, h3_large_reply_survives_stop_sending]}
    ].

protocol_cases() ->
    [
        form_with_file_part,
        text_plain_is_415,
        missing_boundary_is_400,
        truncated_body_is_400,
        bare_lf_is_400,
        too_many_parts_is_400,
        peer_reset_aborts,
        held_events_bound_in_flight
    ].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started(ssl),
    {ok, _} = application:ensure_all_started(crypto),
    {CertFile, KeyFile} = nhttp_test_helpers:certs(),
    case filelib:is_regular(CertFile) of
        true -> [{certfile, CertFile}, {keyfile, KeyFile} | Config];
        false -> {skip, "SSL certificates not found"}
    end.

end_per_suite(_Config) ->
    ok.

init_per_group(Proto, Config) ->
    {ok, Default} = nhttp_req_multipart:opts(#{}),
    {ok, Small} = nhttp_req_multipart:opts(#{max_parts => ?SMALL_MAX_PARTS}),
    Args = #{default => Default, small => Small},
    {Pid, Port} = start_server(Proto, Args, Config),
    true = unlink(Pid),
    [{proto, Proto}, {server, Pid}, {port, Port}, {window, window(Proto, Port)} | Config].

end_per_group(_Proto, Config) ->
    ok = nhttp:stop(?config(server, Config)).

init_per_testcase(_TC, Config) ->
    process_flag(trap_exit, true),
    true = register(?PROBE, self()),
    Config.

end_per_testcase(_TC, _Config) ->
    true = unregister(?PROBE),
    ok.

%%%-----------------------------------------------------------------------------
%%% PURE CASES
%%%-----------------------------------------------------------------------------
opts_rejects_invalid_limits(_Config) ->
    ?assertMatch({ok, _}, nhttp_req_multipart:opts(#{})),
    ?assertMatch({ok, _}, nhttp_req_multipart:opts(#{max_parts => infinity})),
    ?assertEqual(
        {error, {invalid_limit, max_parts}}, nhttp_req_multipart:opts(#{max_parts => 0})
    ),
    ?assertEqual(
        {error, {invalid_limit, max_header_size}},
        nhttp_req_multipart:opts(#{max_header_size => -1})
    ),
    ?assertEqual({error, {invalid_limit, bogus}}, nhttp_req_multipart:opts(#{bogus => 1})).

default_limits_are_finite(_Config) ->
    {ok, Opts} = nhttp_req_multipart:opts(#{}),
    Fields = [{<<"f", (integer_to_binary(N))/binary>>, #{}, <<"v">>} || N <- lists:seq(0, 1000)],
    ?assertEqual(
        {error, {bad_request, too_many_parts}},
        feed_all(Opts, [form_body(?BOUNDARY, Fields)])
    ),
    {ok, Unbounded} = nhttp_req_multipart:opts(#{max_parts => infinity}),
    ?assertMatch({ok, _}, feed_all(Unbounded, [form_body(?BOUNDARY, Fields)])),
    LongValue = binary:copy(<<"x">>, ?DEFAULT_MAX_HEADER_SIZE),
    ?assertEqual(
        {error, {bad_request, header_too_large}},
        feed_all(Opts, raw_part([{<<"x-long">>, LongValue}]))
    ),
    ManyFields = [
        {<<"x-f", (integer_to_binary(N))/binary>>, <<"v">>}
     || N <- lists:seq(0, ?DEFAULT_MAX_HEADERS_COUNT)
    ],
    ?assertEqual(
        {error, {bad_request, too_many_headers}},
        feed_all(Opts, raw_part(ManyFields))
    ).

new_maps_content_type_errors(_Config) ->
    {ok, Opts} = nhttp_req_multipart:opts(#{}),
    New = fun(Headers) -> nhttp_req_multipart:new(request(Headers), Opts) end,
    ?assertEqual({error, {unsupported_media_type, missing_content_type}}, New([])),
    ?assertEqual(
        {error, {unsupported_media_type, not_multipart}},
        New([{<<"content-type">>, <<"text/plain">>}])
    ),
    ?assertEqual(
        {error, {unsupported_media_type, invalid_content_type}},
        New([{<<"content-type">>, <<"multipart/">>}])
    ),
    ?assertEqual(
        {error, {unsupported_media_type, invalid_content_type}},
        New([{<<"content-type">>, content_type()}, {<<"content-type">>, content_type()}])
    ),
    ?assertEqual(
        {error, {bad_request, missing_boundary}},
        New([{<<"content-type">>, <<"multipart/form-data">>}])
    ),
    TooLong = binary:copy(<<"b">>, 71),
    ?assertEqual(
        {error, {bad_request, invalid_boundary}},
        New([{<<"content-type">>, <<"multipart/form-data; boundary=", TooLong/binary>>}])
    ),
    ?assertMatch({ok, _}, New([{<<"content-type">>, content_type()}])),
    ?assertMatch(
        {ok, _},
        New([{<<"content-type">>, <<"multipart/mixed; boundary=", (?BOUNDARY)/binary>>}])
    ).

feed_caller_held_chunks(_Config) ->
    {ok, Opts} = nhttp_req_multipart:opts(#{}),
    Body = form_body(?BOUNDARY, [
        {<<"a">>, #{}, <<"hello">>},
        {<<"f">>, #{filename => <<"f.bin">>}, crypto:strong_rand_bytes(5000)},
        {<<"b">>, #{}, <<"world">>}
    ]),
    {ok, Whole} = feed_all(Opts, [Body]),
    [
        ?assertEqual({ok, Whole}, feed_all(Opts, chunks(Body, Size)))
     || Size <- [1, 2, 3, 7, 64, 1000]
    ],
    ?assertMatch(
        [{headers, _}, {body, <<"hello">>}, end_of_part, {headers, _}, {body, _} | _], Whole
    ),
    ?assertEqual(done, lists:last(Whole)).

feed_empty_data_event(_Config) ->
    {ok, Reader} = new_reader(),
    {ok, [], Reader1} = nhttp_req_multipart:feed({data, <<>>}, Reader),
    {ok, Events, Reader2} = nhttp_req_multipart:feed(
        {data, form_body(?BOUNDARY, [{<<"a">>, #{}, <<"x">>}])}, Reader1
    ),
    ?assertEqual(done, lists:last(Events)),
    ?assertMatch({ok, [], _}, nhttp_req_multipart:feed({data, <<>>}, Reader2)),
    ?assertMatch({ok, [], _}, nhttp_req_multipart:feed({fin, []}, Reader2)).

feed_abort_is_aborted(_Config) ->
    {ok, Reader} = new_reader(),
    Error = {aborted, peer_closed},
    ?assertEqual({error, Error}, nhttp_req_multipart:feed({abort, peer_closed}, Reader)),
    ?assertEqual(none, nhttp_req_multipart:status(Error)),
    ?assertEqual(
        {error, {bad_request, truncated}}, nhttp_req_multipart:feed({fin, []}, Reader)
    ).

status_maps_each_error(_Config) ->
    Status = fun nhttp_req_multipart:status/1,
    ?assertEqual(415, Status({unsupported_media_type, missing_content_type})),
    ?assertEqual(415, Status({unsupported_media_type, invalid_content_type})),
    ?assertEqual(415, Status({unsupported_media_type, not_multipart})),
    ?assertEqual(400, Status({bad_request, missing_boundary})),
    ?assertEqual(400, Status({bad_request, invalid_boundary})),
    [
        ?assertEqual(400, Status({bad_request, Reason}))
     || Reason <- [
            invalid_delimiter,
            bare_lf,
            invalid_header,
            header_too_large,
            too_many_headers,
            too_many_parts,
            truncated
        ]
    ],
    ?assertEqual(none, Status({aborted, {peer_reset, cancel}})).

%%%-----------------------------------------------------------------------------
%%% PROTOCOL CASES
%%%-----------------------------------------------------------------------------
form_with_file_part(Config) ->
    File = crypto:strong_rand_bytes(?FILE_SIZE),
    Parts = [
        {<<"a">>, #{}, <<"hello">>},
        {<<"b">>, #{}, <<"world">>},
        {<<"f">>, #{filename => <<"f.bin">>, content_type => <<"application/octet-stream">>}, File}
    ],
    {200, Body} = post(Config, <<"/form">>, content_type(), form_body(?BOUNDARY, Parts)),
    #{parts := Got, done := true, memory := Memory} = binary_to_term(Body),
    ?assertEqual(expected(Parts), Got),
    Proto = ?config(proto, Config),
    Bound = memory_bound(Proto, ?config(window, Config)),
    ct:pal("~p handler memory, max over data events: ~b octets, bound ~b", [Proto, Memory, Bound]),
    ?assert(Memory < Bound).

text_plain_is_415(Config) ->
    ?assertMatch(
        {415, _}, post(Config, <<"/form">>, <<"text/plain">>, <<"hello">>)
    ).

missing_boundary_is_400(Config) ->
    Body = form_body(?BOUNDARY, [{<<"a">>, #{}, <<"hello">>}]),
    ?assertMatch({400, _}, post(Config, <<"/form">>, <<"multipart/form-data">>, Body)).

truncated_body_is_400(Config) ->
    Body = form_body(?BOUNDARY, [{<<"a">>, #{}, <<"hello">>}]),
    Truncated = binary:part(Body, 0, byte_size(Body) - byte_size(<<"--\r\n">>)),
    ?assertMatch({400, _}, post(Config, <<"/form">>, content_type(), Truncated)).

bare_lf_is_400(Config) ->
    Body =
        <<"--", ?BOUNDARY/binary, "\ncontent-disposition: form-data; name=\"a\"\r\n\r\nx\r\n--",
            ?BOUNDARY/binary, "--\r\n">>,
    ?assertMatch({400, _}, post(Config, <<"/form">>, content_type(), Body)).

too_many_parts_is_400(Config) ->
    Fields = [{<<"f", (integer_to_binary(N))/binary>>, #{}, <<"v">>} || N <- lists:seq(0, 2)],
    Body = form_body(?BOUNDARY, Fields),
    ?assertMatch({400, _}, post(Config, <<"/small">>, content_type(), Body)),
    ?assertMatch({200, _}, post(Config, <<"/form">>, content_type(), Body)).

peer_reset_aborts(Config) ->
    Body = form_body(?BOUNDARY, [{<<"f">>, #{}, binary:copy(<<"z">>, 4096)}]),
    Head = binary:part(Body, 0, 1024),
    Conn = open(Config, <<"/held">>, content_type(), byte_size(Body)),
    Conn1 = send_chunks(Conn, [Head], nofin, none),
    Worker = await_held(),
    Worker ! release,
    ok = reset(Conn1),
    ?assertEqual({error, {aborted, abort_reason(?config(proto, Config))}}, probe_event(Worker)).

held_events_bound_in_flight(Config) ->
    File = binary:copy(<<"0123456789abcdef">>, ?HELD_FILE_SIZE div 16),
    Parts = [{<<"f">>, #{filename => <<"f.bin">>}, File}],
    Body = form_body(?BOUNDARY, Parts),
    Counter = counters:new(2, []),
    Test = self(),
    Sender = spawn_link(fun() ->
        Conn = open(Config, <<"/held">>, content_type(), byte_size(Body)),
        Test ! {opened, self(), Conn},
        Conn1 = send_chunks(Conn, chunks(Body, ?CHUNK), fin, Counter),
        Test ! {sent_all, self()},
        Test ! {done, self(), response(Conn1)}
    end),
    Conn =
        receive
            {opened, Sender, C} -> C
        after ?PROBE_TIMEOUT -> ct:fail(not_opened)
        end,
    G = #{conn => Conn, released => 0, max => 0, sent_all => false},
    {{Status, Resp}, MaxInFlight, Released} = gate(?config(proto, Config), Sender, Counter, G),
    ?assertEqual(200, Status),
    ?assertEqual(byte_size(Body), Released),
    #{parts := Got, memory := Memory} = binary_to_term(Resp),
    ?assertEqual(expected(Parts), Got),
    Window = ?config(window, Config),
    ct:pal(
        "~p held: max in flight ~b octets, window ~p, handler memory ~b octets",
        [?config(proto, Config), MaxInFlight, Window, Memory]
    ),
    case Window of
        none -> ok;
        _ -> ?assert(MaxInFlight =< Window)
    end.

h3_early_reply_stops_body(Config) ->
    Bad = <<"--", ?BOUNDARY/binary, "\nx">>,
    Filler = binary:copy(<<"z">>, ?CHUNK),
    Length = byte_size(Bad) + 2 * ?CHUNK,
    {h3, Drv, H3, StreamId} = open(Config, <<"/form">>, content_type(), Length),
    {ok, H3_1} = nhttp_h3_test_client:send_h3_data(Drv, H3, StreamId, Bad, nofin),
    {ok, H3_2} = nhttp_h3_test_client:send_h3_data(Drv, H3_1, StreamId, Filler, nofin),
    {ok, 400, _Headers, _Body, H3_3} =
        nhttp_h3_test_client:recv_response(Drv, H3_2, StreamId, ?RECV_TIMEOUT),
    ?assertEqual(
        {ok, ?H3_NO_ERROR}, nquic_ctx_driver:await_stop_sending(Drv, StreamId, ?RECV_TIMEOUT)
    ),
    Form = form_body(?BOUNDARY, [{<<"a">>, #{}, <<"hello">>}]),
    {ok, Next, H3_4} = nhttp_h3_test_client:open_request(
        Drv, H3_3, <<"POST">>, <<"/form">>, [{<<"content-type">>, content_type()}], Form, fin
    ),
    ?assertMatch(
        {ok, 200, _, _, _}, nhttp_h3_test_client:recv_response(Drv, H3_4, Next, ?RECV_TIMEOUT)
    ),
    ?assertEqual([{error, {bad_request, bare_lf}}], probe_events()).

h3_large_reply_survives_stop_sending(Config) ->
    {h3, Drv, H3, StreamId} = open(Config, <<"/large-reply">>, content_type(), 2 * ?CHUNK),
    {ok, H3_1} = nhttp_h3_test_client:send_h3_data(
        Drv, H3, StreamId, binary:copy(<<"z">>, ?CHUNK), nofin
    ),
    ?assertEqual(
        {ok, ?H3_NO_ERROR}, nquic_ctx_driver:await_stop_sending(Drv, StreamId, ?RECV_TIMEOUT)
    ),
    {ok, 200, _Headers, Body, _H3_2} =
        nhttp_h3_test_client:recv_response(Drv, H3_1, StreamId, ?RECV_TIMEOUT),
    ?assertEqual(?LARGE_REPLY_SIZE, byte_size(Body)).

duplex_producer_feeds_parts(Config) ->
    File = crypto:strong_rand_bytes(?DUPLEX_FILE_SIZE),
    Parts = [{<<"a">>, #{}, <<"hello">>}, {<<"f">>, #{filename => <<"f.bin">>}, File}],
    {200, Body} = post(Config, <<"/duplex">>, content_type(), form_body(?BOUNDARY, Parts)),
    #{parts := Got, done := true} = binary_to_term(Body),
    ?assertEqual(expected(Parts), Got).

%%%-----------------------------------------------------------------------------
%%% HANDLER
%%%-----------------------------------------------------------------------------
init(Args) ->
    {ok, Args}.

handle_request(#{path := <<"/large-reply">>}, State) ->
    {reply, nhttp_resp:ok(binary:copy(<<"r">>, ?LARGE_REPLY_SIZE)), State};
handle_request(Req, State) ->
    {OptsKey, Mode} = route(nhttp_req:path(Req)),
    case nhttp_req_multipart:new(Req, maps:get(OptsKey, State)) of
        {ok, Reader} -> start(Mode, Reader, State);
        {error, Error} -> error_result(Error, State)
    end.

handle_request_body(Event, {Mode, Reader, Acc}, State) ->
    ok = hold(Mode, Event),
    case step(Event, Reader, Acc) of
        {continue, Reader1, Acc1} -> {accept_body, {Mode, Reader1, Acc1}, State};
        {done, Acc1} -> {reply, nhttp_resp:ok(term_to_binary(summary(Acc1))), State};
        {error, Error} -> error_result(Error, State)
    end.

route(<<"/form">>) -> {default, collect};
route(<<"/small">>) -> {small, collect};
route(<<"/held">>) -> {default, held};
route(<<"/duplex">>) -> {default, duplex}.

start(duplex, Reader, State) ->
    Producer = fun(Send, Recv) -> duplex(Send, Recv, Reader, acc()) end,
    {stream, nhttp_stream:producer(200, [], Producer), State};
start(Mode, Reader, State) ->
    {accept_body, {Mode, Reader, acc()}, State}.

duplex(Send, Recv, Reader, Acc) ->
    case Recv(?RECV_TIMEOUT) of
        timeout ->
            {error, timeout};
        Event ->
            case step(Event, Reader, Acc) of
                {continue, Reader1, Acc1} -> duplex(Send, Recv, Reader1, Acc1);
                {done, Acc1} -> Send(term_to_binary(summary(Acc1)));
                {error, Error} -> Send(term_to_binary({error, Error}))
            end
    end.

step(Event, Reader, Acc) ->
    case nhttp_req_multipart:feed(Event, Reader) of
        {ok, Events, Reader1} ->
            Acc1 = measure(collect(Events, Acc)),
            case Event of
                {data, _} -> {continue, Reader1, Acc1};
                {fin, _} -> {done, Acc1}
            end;
        {error, Error} ->
            probe({error, Error}),
            {error, Error}
    end.

error_result(Error, State) ->
    case nhttp_req_multipart:status(Error) of
        none -> {abort, Error, State};
        Status -> {reply, nhttp_resp:new(Status), State}
    end.

hold(held, {data, Bin}) ->
    probe({held, byte_size(Bin)}),
    receive
        release -> ok
    after ?HOLD_TIMEOUT -> exit(hold_timeout)
    end;
hold(_Mode, _Event) ->
    ok.

acc() ->
    #{part => none, parts => [], done => false, memory => 0}.

collect([], Acc) ->
    Acc;
collect([{headers, Headers} | Rest], Acc) ->
    {ok, #{name := Name}} = nhttp_form_data:part(Headers),
    collect(Rest, Acc#{part := {Name, 0, crypto:hash_init(sha256)}});
collect([{body, Bin} | Rest], #{part := {Name, Size, Hash}} = Acc) ->
    collect(Rest, Acc#{part := {Name, Size + byte_size(Bin), crypto:hash_update(Hash, Bin)}});
collect([end_of_part | Rest], #{part := {Name, Size, Hash}, parts := Parts} = Acc) ->
    collect(Rest, Acc#{part := none, parts := [{Name, Size, crypto:hash_final(Hash)} | Parts]});
collect([done | Rest], Acc) ->
    collect(Rest, Acc#{done := true}).

measure(#{memory := Max} = Acc) ->
    true = garbage_collect(),
    [{memory, Heap}, {binary, Bins}] = erlang:process_info(self(), [memory, binary]),
    Total = Heap + lists:sum([Size || {_, Size, _} <- Bins]),
    Acc#{memory := max(Max, Total)}.

summary(#{parts := Parts, done := Done, memory := Memory}) ->
    #{parts => lists:reverse(Parts), done => Done, memory => Memory}.

probe(Event) ->
    case whereis(?PROBE) of
        undefined -> ok;
        Pid -> Pid ! {probe, self(), Event}
    end.

%%%-----------------------------------------------------------------------------
%%% CLIENT
%%%-----------------------------------------------------------------------------
post(Config, Path, ContentType, Body) ->
    Conn = open(Config, Path, ContentType, byte_size(Body)),
    response(send_chunks(Conn, chunks(Body, ?CHUNK), fin, none)).

open(Config, Path, ContentType, Length) ->
    open(?config(proto, Config), ?config(port, Config), Path, ContentType, Length, Config).

open(h1, Port, Path, ContentType, Length, _Config) ->
    {ok, Sock} = gen_tcp:connect("127.0.0.1", Port, [binary, {active, false}]),
    Head = [
        <<"POST ">>,
        Path,
        <<" HTTP/1.1\r\nhost: localhost\r\ncontent-type: ">>,
        ContentType,
        <<"\r\ncontent-length: ">>,
        integer_to_binary(Length),
        <<"\r\n\r\n">>
    ],
    ok = gen_tcp:send(Sock, Head),
    {h1, Sock};
open(h2, Port, Path, ContentType, Length, Config) ->
    {ok, Sock} = nhttp_test_helpers:h2_connect(Port),
    ok = nhttp_test_helpers:h2_send_headers(
        Sock, 1, Path, Length, false, [{<<"content-type">>, ContentType}]
    ),
    {h2, Sock, #{conn => ?H2_DEFAULT_WINDOW, stream => ?config(window, Config), frames => []}};
open(h3, Port, Path, ContentType, Length, _Config) ->
    {Drv, H3} = nhttp_h3_test_client:connect(Port),
    Headers = [
        {<<"content-type">>, ContentType}, {<<"content-length">>, integer_to_binary(Length)}
    ],
    {ok, StreamId, H3_1} = nhttp_h3_test_client:open_request(
        Drv, H3, <<"POST">>, Path, Headers, <<>>, nofin
    ),
    {h3, Drv, H3_1, StreamId}.

send_chunks(Conn, [], _Fin, _Counter) ->
    Conn;
send_chunks(Conn, [Chunk], fin, Counter) ->
    ok = mark_header(Counter, Conn, Chunk),
    Conn1 = send_chunk(Conn, Chunk, fin),
    count(Counter, Chunk),
    Conn1;
send_chunks(Conn, [Chunk | Rest], Fin, Counter) ->
    ok = mark_header(Counter, Conn, Chunk),
    Conn1 = send_chunk(Conn, Chunk, nofin),
    count(Counter, Chunk),
    send_chunks(Conn1, Rest, Fin, Counter).

send_chunk({h1, Sock} = Conn, Chunk, _Fin) ->
    ok = gen_tcp:send(Sock, Chunk),
    Conn;
send_chunk({h2, Sock, Windows}, Chunk, Fin) ->
    Windows1 = h2_credit(Sock, byte_size(Chunk), Windows),
    ok = nhttp_test_helpers:h2_send_data(Sock, 1, Chunk, Fin =:= fin),
    #{conn := C, stream := S} = Windows1,
    {h2, Sock, Windows1#{conn := C - byte_size(Chunk), stream := S - byte_size(Chunk)}};
send_chunk({h3, Drv, H3, StreamId}, Chunk, Fin) ->
    {ok, H3_1} = nhttp_h3_test_client:send_h3_data(Drv, H3, StreamId, Chunk, Fin),
    {h3, Drv, H3_1, StreamId}.

h2_credit(Sock, Size, #{conn := C, stream := S, frames := Frames} = Windows) when
    C < Size; S < Size
->
    case nhttp_test_helpers:h2_recv_frame(Sock) of
        {window_update, 0, Inc} -> h2_credit(Sock, Size, Windows#{conn := C + Inc});
        {window_update, 1, Inc} -> h2_credit(Sock, Size, Windows#{stream := S + Inc});
        Frame -> h2_credit(Sock, Size, Windows#{frames := [Frame | Frames]})
    end;
h2_credit(_Sock, _Size, Windows) ->
    Windows.

mark_header(none, _Conn, _Chunk) ->
    ok;
mark_header(Counter, {h3, _Drv, _H3, _StreamId}, Chunk) ->
    {ok, Frame} = nhttp_h3_frame:data(Chunk),
    counters:put(Counter, 2, iolist_size(Frame) - byte_size(Chunk));
mark_header(_Counter, _Conn, _Chunk) ->
    ok.

count(none, _Chunk) ->
    ok;
count(Counter, Chunk) ->
    counters:add(Counter, 1, byte_size(Chunk)).

reset({h1, Sock}) ->
    gen_tcp:close(Sock);
reset({h2, Sock, _Windows}) ->
    nhttp_test_helpers:h2_send_rst_stream(Sock, 1, ?H2_CANCEL);
reset({h3, Drv, _H3, StreamId}) ->
    nhttp_h3_test_client:reset_stream(Drv, StreamId, ?H3_REQUEST_CANCELLED).

response({h1, Sock}) ->
    h1_response(Sock, <<>>);
response({h2, Sock, #{frames := Read}}) ->
    Frames = lists:reverse(Read, nhttp_test_helpers:h2_recv_stream(Sock, 1, ?RECV_TIMEOUT)),
    Status = binary_to_integer(nhttp_test_helpers:h2_response_status(Frames)),
    {Status, nhttp_test_helpers:h2_response_body(Frames, 1)};
response({h3, Drv, H3, StreamId}) ->
    {ok, Status, _Headers, Body, _H3_1} =
        nhttp_h3_test_client:recv_response(Drv, H3, StreamId, ?RECV_TIMEOUT),
    {Status, Body}.

h1_response(Sock, Acc) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, Rest] ->
            [<<"HTTP/1.1 ", Code:3/binary, _/binary>> | Lines] =
                binary:split(Head, <<"\r\n">>, [global]),
            {binary_to_integer(Code), h1_body(Sock, Rest, content_length(Lines))};
        [_] ->
            {ok, Data} = gen_tcp:recv(Sock, 0, ?RECV_TIMEOUT),
            h1_response(Sock, <<Acc/binary, Data/binary>>)
    end.

h1_body(_Sock, Rest, Length) when byte_size(Rest) >= Length ->
    binary:part(Rest, 0, Length);
h1_body(Sock, Rest, Length) ->
    {ok, Data} = gen_tcp:recv(Sock, 0, ?RECV_TIMEOUT),
    h1_body(Sock, <<Rest/binary, Data/binary>>, Length).

content_length(Lines) ->
    [Length] = [
        binary_to_integer(string:trim(Value))
     || Line <- Lines,
        [Name, Value] <- [binary:split(Line, <<":">>)],
        string:lowercase(Name) =:= <<"content-length">>
    ],
    Length.

gate(Proto, Sender, Counter, #{released := Released, max := Max} = G) ->
    receive
        {probe, Worker, {held, Size}} ->
            {Sent, G1} = sent(Proto, Sender, Counter, G),
            Worker ! release,
            gate(Proto, Sender, Counter, G1#{
                released := Released + Size, max := max(Max, Sent - Released)
            });
        {sent_all, Sender} ->
            gate(Proto, Sender, Counter, G#{sent_all := true});
        {done, Sender, Response} ->
            {Response, Max, Released}
    after ?PROBE_TIMEOUT ->
        ct:fail({gate_timeout, Released})
    end.

sent(h3, Sender, Counter, #{sent_all := false, conn := {h3, Drv, _H3, _StreamId}} = G) ->
    sent_when_blocked(Drv, Sender, Counter, G, erlang:monotonic_time(millisecond) + ?PROBE_TIMEOUT);
sent(_Proto, _Sender, Counter, G) ->
    {counters:get(Counter, 1), G}.

sent_when_blocked(Drv, Sender, Counter, G, Deadline) ->
    case nquic_ctx_driver:send_blocked(Drv, ?PROBE_TIMEOUT) of
        {blocked, Accepted} ->
            Partial = max(0, Accepted - counters:get(Counter, 2)),
            {counters:get(Counter, 1) + Partial, G};
        not_blocked ->
            receive
                {sent_all, Sender} -> {counters:get(Counter, 1), G#{sent_all := true}}
            after 0 ->
                case erlang:monotonic_time(millisecond) < Deadline of
                    true -> sent_when_blocked(Drv, Sender, Counter, G, Deadline);
                    false -> ct:fail(sender_not_blocked)
                end
            end
    end.

await_held() ->
    receive
        {probe, Worker, {held, _Size}} -> Worker
    after ?PROBE_TIMEOUT ->
        ct:fail(no_held_event)
    end.

probe_event(Worker) ->
    receive
        {probe, Worker, Event} -> Event
    after ?PROBE_TIMEOUT ->
        ct:fail(no_probe_event)
    end.

probe_events() ->
    receive
        {probe, _Worker, Event} -> [Event | probe_events()]
    after 0 -> []
    end.

abort_reason(h1) -> peer_closed;
abort_reason(h2) -> {peer_reset, cancel};
abort_reason(h3) -> {peer_reset, h3_request_cancelled}.

%%%-----------------------------------------------------------------------------
%%% SERVER
%%%-----------------------------------------------------------------------------
start_server(h1, Args, _Config) ->
    {ok, Pid, Port} = nhttp_test_helpers:start(#{
        handler => ?MODULE, handler_args => Args, versions => [http1_1]
    }),
    {Pid, Port};
start_server(h2, Args, _Config) ->
    nhttp_test_helpers:h2_start_server(?MODULE, #{handler_args => Args});
start_server(h3, Args, Config) ->
    {ok, Pid} = nhttp:start_link(#{
        port => 0,
        handler => ?MODULE,
        handler_args => Args,
        versions => [http3],
        tls => #{certfile => ?config(certfile, Config), keyfile => ?config(keyfile, Config)}
    }),
    {ok, Port} = nhttp:get_port(Pid),
    {Pid, Port}.

window(h1, _Port) ->
    none;
window(h2, Port) ->
    Settings = nhttp_test_helpers:h2_server_settings(Port),
    proplists:get_value(?H2_SETTINGS_INITIAL_WINDOW_SIZE, Settings, ?H2_DEFAULT_WINDOW);
window(h3, Port) ->
    {Drv, _H3} = nhttp_h3_test_client:connect(Port),
    {ok, #{remote_params := Params}} = nquic_ctx_driver:info(Drv),
    ok = nquic_ctx_driver:close(Drv),
    Params#transport_params.initial_max_stream_data_bidi_remote.

memory_bound(h3, Window) ->
    2 * Window;
memory_bound(_Proto, _Window) ->
    ?H1_H2_MEMORY_BOUND.

%%%-----------------------------------------------------------------------------
%%% BODIES
%%%-----------------------------------------------------------------------------
content_type() ->
    <<"multipart/form-data; boundary=", (?BOUNDARY)/binary>>.

form_body(Boundary, Parts) ->
    Encoded = [{field_headers(Name, Opts), Data} || {Name, Opts, Data} <- Parts],
    {ok, Body} = nhttp_multipart:encode(Boundary, Encoded),
    iolist_to_binary(Body).

field_headers(Name, Opts) ->
    {ok, Headers} = nhttp_form_data:headers(Name, Opts),
    Headers.

raw_part(Fields) ->
    {ok, Body} = nhttp_multipart:encode(?BOUNDARY, [{Fields, <<"v">>}]),
    [iolist_to_binary(Body)].

expected(Parts) ->
    [{Name, byte_size(Data), crypto:hash(sha256, Data)} || {Name, _Opts, Data} <- Parts].

chunks(Bin, Size) when byte_size(Bin) =< Size ->
    [Bin];
chunks(Bin, Size) ->
    <<Chunk:Size/binary, Rest/binary>> = Bin,
    [Chunk | chunks(Rest, Size)].

request(Headers) ->
    #{
        method => post,
        path => <<"/">>,
        scheme => <<"https">>,
        authority => <<"localhost">>,
        version => {1, 1},
        headers => Headers
    }.

new_reader() ->
    {ok, Opts} = nhttp_req_multipart:opts(#{}),
    nhttp_req_multipart:new(request([{<<"content-type">>, content_type()}]), Opts).

feed_all(Opts, Chunks) ->
    {ok, Reader} = nhttp_req_multipart:new(request([{<<"content-type">>, content_type()}]), Opts),
    feed_all_chunks(Chunks, Reader, []).

feed_all_chunks([], Reader, Acc) ->
    case nhttp_req_multipart:feed({fin, []}, Reader) of
        {ok, Events, _Reader1} -> {ok, merge_bodies(lists:append(lists:reverse([Events | Acc])))};
        {error, _} = Error -> Error
    end;
feed_all_chunks([Chunk | Rest], Reader, Acc) ->
    case nhttp_req_multipart:feed({data, Chunk}, Reader) of
        {ok, Events, Reader1} -> feed_all_chunks(Rest, Reader1, [Events | Acc]);
        {error, _} = Error -> Error
    end.

merge_bodies([{body, A}, {body, B} | Rest]) ->
    merge_bodies([{body, <<A/binary, B/binary>>} | Rest]);
merge_bodies([Event | Rest]) ->
    [Event | merge_bodies(Rest)];
merge_bodies([]) ->
    [].
