%%%-----------------------------------------------------------------------------
%%% @doc Test suite for nhttp_sse module.
%%% @end
%%%-----------------------------------------------------------------------------
-module(nhttp_sse_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-compile([export_all, nowarn_export_all]).

%%%-----------------------------------------------------------------------------
%%% CT CALLBACKS
%%%-----------------------------------------------------------------------------

all() ->
    [
        headers_test,
        headers_with_extra_test,
        simple_event_test,
        named_event_test,
        multiline_data_test,
        id_test,
        retry_test,
        full_event_test,
        data_iolist_test,
        data_cr_test,
        data_crlf_test,
        data_mixed_line_breaks_test,
        data_trailing_cr_test,
        data_round_trip_exhaustive_test,
        event_type_line_break_test,
        id_invalid_test,
        comment_test
    ].

init_per_suite(Config) ->
    Config.

end_per_suite(_Config) ->
    ok.

%%%-----------------------------------------------------------------------------
%%% TEST CASES
%%%-----------------------------------------------------------------------------

headers_test(_Config) ->
    Headers = nhttp_sse:headers(),
    ?assertEqual(
        [
            {<<"content-type">>, <<"text/event-stream">>},
            {<<"cache-control">>, <<"no-cache">>}
        ],
        Headers
    ).

headers_with_extra_test(_Config) ->
    Extra = [{<<"x-custom">>, <<"value">>}],
    Headers = nhttp_sse:headers(Extra),
    ?assertEqual(
        [
            {<<"content-type">>, <<"text/event-stream">>},
            {<<"cache-control">>, <<"no-cache">>},
            {<<"x-custom">>, <<"value">>}
        ],
        Headers
    ).

simple_event_test(_Config) ->
    Event = nhttp_sse:event(<<"hello">>),
    Bin = iolist_to_binary(Event),
    ?assertEqual(<<"data: hello\n\n">>, Bin).

named_event_test(_Config) ->
    {ok, Event} = nhttp_sse:event(<<"message">>, <<"hello">>),
    Bin = iolist_to_binary(Event),
    ?assertEqual(<<"event: message\ndata: hello\n\n">>, Bin).

multiline_data_test(_Config) ->
    Event = nhttp_sse:event(<<"line1\nline2\nline3">>),
    Bin = iolist_to_binary(Event),
    ?assertEqual(<<"data: line1\ndata: line2\ndata: line3\n\n">>, Bin).

id_test(_Config) ->
    {ok, Id} = nhttp_sse:id(<<"12345">>),
    Bin = iolist_to_binary(Id),
    ?assertEqual(<<"id: 12345\n">>, Bin).

retry_test(_Config) ->
    Retry = nhttp_sse:retry(5000),
    Bin = iolist_to_binary(Retry),
    ?assertEqual(<<"retry: 5000\n">>, Bin).

full_event_test(_Config) ->
    {ok, Id} = nhttp_sse:id(<<"msg-001">>),
    {ok, Named} = nhttp_sse:event(<<"notification">>, <<"You have mail">>),
    Event = [Id, Named, nhttp_sse:retry(3000)],
    Bin = iolist_to_binary(Event),
    Expected = <<"id: msg-001\nevent: notification\ndata: You have mail\n\nretry: 3000\n">>,
    ?assertEqual(Expected, Bin).

data_iolist_test(_Config) ->
    IOList = ["hello", <<" ">>, "world"],
    Event = nhttp_sse:data(IOList),
    Bin = iolist_to_binary(Event),
    ?assertEqual(<<"data: hello world\n\n">>, Bin).

data_cr_test(_Config) ->
    ?assertEqual(<<"data: a\ndata: b\n\n">>, iolist_to_binary(nhttp_sse:data(<<"a\rb">>))).

data_crlf_test(_Config) ->
    ?assertEqual(<<"data: a\ndata: b\n\n">>, iolist_to_binary(nhttp_sse:data(<<"a\r\nb">>))).

data_mixed_line_breaks_test(_Config) ->
    ?assertEqual(
        <<"data: a\ndata: \ndata: b\n\n">>,
        iolist_to_binary(nhttp_sse:data(<<"a\r\r\nb">>))
    ),
    ?assertEqual(
        <<"data: a\ndata: retry: 1\n\n">>,
        iolist_to_binary(nhttp_sse:event(<<"a\rretry: 1">>))
    ).

data_trailing_cr_test(_Config) ->
    ?assertEqual(<<"data: a\ndata: \n\n">>, iolist_to_binary(nhttp_sse:data(<<"a\r">>))).

data_round_trip_exhaustive_test(_Config) ->
    Inputs = [list_to_binary(L) || N <- lists:seq(0, 5), L <- words([$a, $\r, $\n], N)],
    ?assertEqual(364, length(Inputs)),
    lists:foreach(fun assert_data_round_trip/1, Inputs).

event_type_line_break_test(_Config) ->
    lists:foreach(
        fun(Type) ->
            ?assertEqual({error, invalid_event_type}, nhttp_sse:event(Type, <<"x">>))
        end,
        [<<"a\nb">>, <<"a\rb">>, <<"a\r\nb">>, <<"\n">>, [<<"ab">>, "c\r"], [<<"ab">>, [$\n]]]
    ).

id_invalid_test(_Config) ->
    lists:foreach(
        fun(Id) -> ?assertEqual({error, invalid_id}, nhttp_sse:id(Id)) end,
        [
            <<"1\r">>,
            <<"1\n">>,
            <<"1\r\n">>,
            <<"1", 0>>,
            <<"7\n\ndata: x">>,
            [<<"7">>, <<0>>],
            [<<"7">>, "\r"]
        ]
    ).

comment_test(_Config) ->
    ?assertEqual(<<": \n">>, iolist_to_binary(nhttp_sse:comment(<<>>))),
    ?assertEqual(<<": keepalive\n">>, iolist_to_binary(nhttp_sse:comment(<<"keepalive">>))),
    Multi = iolist_to_binary(nhttp_sse:comment(["a\nb\r\nc", <<"\rd">>])),
    ?assertEqual(<<": a\n: b\n: c\n: d\n">>, Multi),
    {Events, Pending} = parse_stream(Multi),
    ?assertEqual([], Events),
    ?assertEqual(
        [{comment, <<" a">>}, {comment, <<" b">>}, {comment, <<" c">>}, {comment, <<" d">>}],
        Pending
    ).

%%%-----------------------------------------------------------------------------
%%% HELPERS
%%%-----------------------------------------------------------------------------

assert_data_round_trip(Input) ->
    Encoded = iolist_to_binary(nhttp_sse:data(Input)),
    {Events, Pending} = parse_stream(Encoded),
    ?assertEqual([], Pending, Input),
    [Fields] = Events,
    ?assertEqual([], [F || {Name, _} = F <- Fields, Name =/= <<"data">>], Input),
    ?assertEqual(normalize_line_breaks(Input), dispatched_data(Fields), Input).

dispatched_data(Fields) ->
    Buffer = iolist_to_binary([[Value, $\n] || {<<"data">>, Value} <- Fields]),
    binary:part(Buffer, 0, byte_size(Buffer) - 1).

normalize_line_breaks(Bin) ->
    binary:replace(binary:replace(Bin, <<"\r\n">>, <<"\n">>, [global]), <<"\r">>, <<"\n">>, [global]).

parse_field(<<$:, Comment/binary>>) ->
    {comment, Comment};
parse_field(Line) ->
    case binary:split(Line, <<":">>) of
        [Name, <<" ", Value/binary>>] -> {Name, Value};
        [Name, Value] -> {Name, Value};
        [Name] -> {Name, <<>>}
    end.

parse_stream(Bin) ->
    {Lines, <<>>} = split_stream_lines(Bin, <<>>, []),
    group_events(Lines, [], []).

group_events([], Current, Events) ->
    {lists:reverse(Events), lists:reverse(Current)};
group_events([<<>> | Rest], Current, Events) ->
    Fields = [F || {Name, _} = F <- lists:reverse(Current), Name =/= comment],
    group_events(Rest, [], [Fields | Events]);
group_events([Line | Rest], Current, Events) ->
    group_events(Rest, [parse_field(Line) | Current], Events).

split_stream_lines(<<"\r\n", Rest/binary>>, Line, Lines) ->
    split_stream_lines(Rest, <<>>, [Line | Lines]);
split_stream_lines(<<"\r", Rest/binary>>, Line, Lines) ->
    split_stream_lines(Rest, <<>>, [Line | Lines]);
split_stream_lines(<<"\n", Rest/binary>>, Line, Lines) ->
    split_stream_lines(Rest, <<>>, [Line | Lines]);
split_stream_lines(<<C, Rest/binary>>, Line, Lines) ->
    split_stream_lines(Rest, <<Line/binary, C>>, Lines);
split_stream_lines(<<>>, Line, Lines) ->
    {lists:reverse(Lines), Line}.

words(_Alphabet, 0) ->
    [[]];
words(Alphabet, N) ->
    [[C | W] || C <- Alphabet, W <- words(Alphabet, N - 1)].
