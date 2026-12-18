open Lwt.Syntax

type config = {
  listen_port : int;
  binance_api : string;
  max_requests_per_minute : int;
  enable_whitelist : bool;
  whitelist_ips : string list;
  default_interval : string;
  default_limit : int;
  cleanup_interval_seconds : int;
}

let load_config path =
  let json = Yojson.Safe.from_file path in
  let open Yojson.Safe.Util in
  {
    listen_port = json |> member "listen_port" |> to_int;
    binance_api = json |> member "binance_api" |> to_string;
    max_requests_per_minute = json |> member "max_requests_per_minute" |> to_int;
    enable_whitelist = json |> member "enable_whitelist" |> to_bool;
    whitelist_ips = json |> member "whitelist_ips" |> to_list |> List.map to_string;
    default_interval = json |> member "default_interval" |> to_string;
    default_limit = json |> member "default_limit" |> to_int;
    cleanup_interval_seconds = json |> member "cleanup_interval_seconds" |> to_int;
  }

module RateLimiter = struct
  let store = Hashtbl.create 256
  let mutex = Lwt_mutex.create ()

  let allow ip max =
    let* () = Lwt_mutex.lock mutex in
    let now = Unix.gettimeofday () in
    let timestamps = Hashtbl.find_opt store ip |> Option.value ~default:[] in
    let fresh = List.filter (fun ts -> now -. ts < 60.0) timestamps in
    let allowed = List.length fresh < max in
    let updated = if allowed then now :: fresh else fresh in
    Hashtbl.replace store ip updated;
    Lwt_mutex.unlock mutex;
    Lwt.return allowed

  let cleanup () =
    let* () = Lwt_mutex.lock mutex in
    let now = Unix.gettimeofday () in
    Hashtbl.filter_map_inplace
      (fun _ ts ->
        let fresh = List.filter (fun t -> now -. t < 60.0) ts in
        if fresh = [] then None else Some fresh)
      store;
    Lwt_mutex.unlock mutex;
    Lwt.return_unit
end

let to_clean_string = function
  | `String s -> s
  | `Int i -> string_of_int i
  | `Float f ->
      if f = floor f then string_of_int (int_of_float f)
      else Printf.sprintf "%.8f" f
  | _ -> ""

let format_time_ms ms =
  let sec = float_of_int ms /. 1000.0 in
  let tm = Unix.gmtime sec in
  Printf.sprintf "%04d%02d%02d%02d%02d%02d"
    (tm.Unix.tm_year + 1900) (tm.Unix.tm_mon + 1) tm.Unix.tm_mday
    tm.Unix.tm_hour tm.Unix.tm_min tm.Unix.tm_sec

let to_marker open_s close_s =
  try
    let o = float_of_string open_s in
    let c = float_of_string close_s in
    if abs_float (c -. o) < 1e-8 then "F"
    else if c > o then "U"
    else "D"
  with _ -> "F"

let get_real_ip headers =
  let open Cohttp.Header in
  match get headers "x-forwarded-for" with
  | Some xff ->
      (match String.split_on_char ',' xff with
       | h :: _ -> String.trim h
       | [] -> "127.0.0.1")
  | None ->
      match get headers "x-real-ip" with
      | Some ip -> ip
      | None -> "127.0.0.1"

let is_allowed cfg ip =
  if not cfg.enable_whitelist then true
  else List.mem ip cfg.whitelist_ips
       || List.mem ip ["127.0.0.1"; "::1"; "localhost"]

let kline_to_json k =
  if List.length k < 12 then
    `Assoc [("marker", `String "F")]
  else
    let get i = to_clean_string (List.nth k i) in
    let open_time = get 0 in
    let open_ = get 1 in
    let high = get 2 in
    let low = get 3 in
    let close = get 4 in
    let amo = get 5 in
    let close_time = get 6 in
    let amo_price = get 7 in
    let amo_num = get 8 in
    let amo_buy = get 9 in
    let amo_buy_price = get 10 in
    let unknown = get 11 in
    let date_str =
      try format_time_ms (int_of_string open_time)
      with _ -> open_time
    in
    let marker = to_marker open_ close in
    `Assoc [
      ("date_str", `String date_str);
      ("open", `String open_);
      ("close", `String close);
      ("high", `String high);
      ("low", `String low);
      ("amo", `String amo);
      ("data_time", `String "");
      ("open_time", `String open_time);
      ("close_time", `String close_time);
      ("amo_price", `String amo_price);
      ("amo_num", `String amo_num);
      ("amo_buy", `String amo_buy);
      ("amo_buy_price", `String amo_buy_price);
      ("unknown", `String unknown);
      ("marker", `String marker);
    ]

let handle_kline cfg req =
  let uri = Cohttp.Request.uri req in
  let headers = Cohttp.Request.headers req in
  let ip = get_real_ip headers in
  if not (is_allowed cfg ip) then
    Cohttp_lwt_unix.Server.respond_string ~status:`Forbidden
      ~body:{|{"error":"forbidden"}|} ()
  else
    let* allowed = RateLimiter.allow ip cfg.max_requests_per_minute in
    if not allowed then
      Cohttp_lwt_unix.Server.respond_string ~status:`Too_many_requests
        ~body:{|{"error":"too many requests"}|} ()
    else
      let query = Uri.query uri in
      let get_param name default =
        match List.assoc_opt name query with
        | Some (h :: _) -> h
        | _ -> default
      in
      let symbol = get_param "symbol" "BTCUSDT" in
      let interval = get_param "interval" cfg.default_interval in
      let limit_str = get_param "limit" (string_of_int cfg.default_limit) in
      let limit =
        try max 1 (min 1000 (int_of_string limit_str))
        with _ -> cfg.default_limit
      in
      let base =
        let s = String.trim cfg.binance_api in
        if String.length s > 0 && s.[String.length s - 1] = '/' then
          String.sub s 0 (String.length s - 1)
        else s
      in
      let url = Printf.sprintf "%s/api/v3/uiKlines?symbol=%s&interval=%s&limit=%d"
        base symbol interval limit in
      let* resp, body = Cohttp_lwt_unix.Client.get (Uri.of_string url) in
      let status = Cohttp.Response.status resp in
      if status <> `OK then
        Cohttp_lwt_unix.Server.respond_string ~status:`Bad_gateway
          ~body:{|{"error":"bad gateway"}|} ()
      else
        let* body_str = Cohttp_lwt.Body.to_string body in
        match Yojson.Safe.from_string body_str with
        | `List klines ->
            let items = List.map (function
              | `List k -> kline_to_json k
              | _ -> `Assoc [("marker", `String "F")]) klines in
            let markers = List.map (function
              | `Assoc fields ->
                  (match List.assoc_opt "marker" fields with
                   | Some (`String s) -> s
                   | _ -> "")
              | _ -> "") items |> String.concat "" in
            let result = `Assoc [
              ("symbol", `String symbol);
              ("interval", `String interval);
              ("limit", `Int limit);
              ("count", `Int (List.length items));
              ("markers", `String markers);
              ("legend", `String "U=Up (Bullish), D=Down (Bearish), F=Flat");
              ("data", `List items);
            ] in
            let body = Yojson.Safe.to_string result in
            Cohttp_lwt_unix.Server.respond_string ~status:`OK
              ~headers:(Cohttp.Header.init_with "Content-Type" "application/json")
              ~body ()
        | _ ->
            Cohttp_lwt_unix.Server.respond_string ~status:`Bad_gateway
              ~body:{|{"error":"bad gateway"}|} ()

let handler cfg _conn req body =
  (* Drain request body to avoid issues *)
  let* () = Cohttp_lwt.Body.drain_body body in
  let uri = Cohttp.Request.uri req in
  let path = Uri.path uri in
  Lwt.catch
    (fun () ->
      match path with
      | "/" ->
          let headers = Cohttp.Header.init_with "Location" "/kline" in
          Cohttp_lwt_unix.Server.respond_string ~status:`Found ~headers ~body:"" ()
      | "/health" ->
          let body = `Assoc [("status", `String "ok")] |> Yojson.Safe.to_string in
          Cohttp_lwt_unix.Server.respond_string ~status:`OK ~body ()
      | "/kline" ->
          handle_kline cfg req
      | _ ->
          Cohttp_lwt_unix.Server.respond_string ~status:`Not_found ~body:"Not Found" ())
    (fun exn ->
      Printf.eprintf "[ERROR] %s\n%!" (Printexc.to_string exn);
      Printexc.print_backtrace stderr;
      Cohttp_lwt_unix.Server.respond_string ~status:`Internal_server_error
        ~body:{|{"error":"internal server error"}|} ())

let cleanup_loop interval =
  let rec loop () =
    let* () = Lwt_unix.sleep (float_of_int interval) in
    let* () = RateLimiter.cleanup () in
    loop ()
  in
  loop ()

let () =
  Printexc.record_backtrace true;
  Lwt_main.run begin
    let config_path = if Array.length Sys.argv > 1 then Sys.argv.(1) else "config.json" in
    let cfg = load_config config_path in
    Printf.printf "Starting Binance Kline Markers (OCaml) on port %d\n" cfg.listen_port;
    Printf.printf "Config loaded from: %s\n" config_path;
    Printf.printf "Example: curl \"http://127.0.0.1:%d/kline?symbol=BTCUSDT&interval=%s&limit=%d\"\n%!"
      cfg.listen_port cfg.default_interval cfg.default_limit;

    let server =
      Cohttp_lwt_unix.Server.create
        ~mode:(`TCP (`Port cfg.listen_port))
        (Cohttp_lwt_unix.Server.make ~callback:(handler cfg) ())
    in
    Lwt.pick [server; cleanup_loop cfg.cleanup_interval_seconds]
  end