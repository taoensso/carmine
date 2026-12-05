(ns taoensso.carmine-v4.ring
  "Carmine v4 Ring session store. Requires `ring/ring-core`.

    (require '[ring.middleware.session :refer [wrap-session]])
    (wrap-session handler {:store (carmine-store mgr)})

  Preview: this API may still change before the final v4 release.

  Port of `taoensso.carmine.ring` (Carmine v3) to Carmine v4 connection
  managers. Uses the same session keys and data format as v3, so v3 and v4
  stores can share sessions."
  {:author "Peter Taoussanis (@ptaoussanis)"}
  (:require
   [ring.middleware.session.store :as store]
   [taoensso.encore     :as enc]
   [taoensso.truss      :as truss]
   [taoensso.trove      :as trove]
   [taoensso.carmine-v4 :as car]
   [taoensso.carmine-v4.resp.common :as com]
   [taoensso.carmine-v4.conns       :as conns]
   [taoensso.carmine-v4.utils       :as utils]))

(defn- have-mgr
  "Returns the connection manager for given `conn-mgr` (a manager or delay
  of one), or throws."
  [conn-mgr]
  (let [mgr (force conn-mgr)]
    (when-not (car/conn-manager? mgr)
      (utils/invalid-manager! "[Carmine/ring]" :carmine.ring/invalid-manager
        'carmine-store mgr))

    ;; Writes need a master, and replica reads can miss a session just written
    (when (get-in (conns/mgr-conn-opts mgr) [:server :sentinel-opts :prefer-read-replica?])
      (truss/ex-info! "[Carmine/ring] Session store requires a Redis master connection"
        {:eid :carmine.ring/replica-manager-not-supported}))
    mgr))

(defmacro ^:private isolated
  "Evaluates body with default reply decoding and auto freeze/thaw, ignoring
  any ambient reply bindings. Ambient Nippy options (e.g. for encryption)
  are preserved."
  [& body]
  `(enc/binding*
     [car/*auto-freeze?*     true
      car/*auto-thaw?*       true
      com/*natural-replies?* false
      com/*read-mode*        nil
      com/*parser*           nil]
     ~@body))

(def ^:private uuid-pattern #"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")

(defn- session-key?
  "Returns true iff `k` has the form of a key created by a store with given
  key prefix (incl. trailing colon). Session keys come from untrusted
  cookies, so the store never touches other Redis keys."
  [^String prefix k]
  (boolean
    (when (string? k)
      (let [k ^String k]
        (and
          (== (.length k) (+ (.length prefix) 36))
          (.startsWith k prefix)
          (re-matches uuid-pattern (subs k (.length prefix))))))))

(comment (session-key? "p:" (str "p:" (enc/uuid-str))))

(defn- thaw-error? [e]
  (and
    (identical? (:eid (ex-data e)) :carmine/reply-errors)
    (identical? (:eid (ex-data (ex-cause e))) :carmine.read/nippy-thaw-error)))

(deftype CarmineSessionStore [conn-mgr key-prefix prefix ttl-secs extend-on-read?]
  store/SessionStore
  (read-session [_ k]
    (when (session-key? prefix k)
      (try
        (car/wcar (have-mgr conn-mgr)
          (isolated
            (if (and extend-on-read? ttl-secs)
              (car/getex k "EX" ttl-secs)
              (car/get   k))))
        (catch clojure.lang.ExceptionInfo e
          (if (thaw-error? e)
            (do
              ;; Like an unknown session, so the user gets a new one.
              ;; NB don't log key or error details: they may include secrets.
              (trove/log!
                {:level :warn, :id :carmine.ring/unreadable-session
                 :msg  "[Carmine/ring] Couldn't thaw session data, treating as no session"
                 :data {:key-prefix key-prefix, :cause-type (type (ex-cause (ex-cause e)))}})
              nil)
            (throw e))))))

  (write-session [_ k data]
    (let [mgr (have-mgr conn-mgr)]
      (if (nil? k)
        (let [k (str prefix (enc/uuid-str))]
          (car/wcar mgr
            (isolated
              (if ttl-secs
                (car/set k data "EX" ttl-secs)
                (car/set k data))))
          k)
        (do
          ;; Only update existing sessions, so a request that read a session
          ;; before it was deleted (e.g. on logout) or expired can't restore it
          (when (session-key? prefix k)
            (car/wcar mgr
              (isolated
                (if ttl-secs
                  (car/set k data "XX" "EX" ttl-secs)
                  (car/set k data "XX")))))
          k))))

  (delete-session [_ k]
    (when (session-key? prefix k)
      (car/wcar (have-mgr conn-mgr) (isolated (car/del k))))
    nil)

  Object
  (toString [this]
    (enc/str-impl this "taoensso.carmine-v4.CarmineSessionStore"
      {:key-prefix key-prefix, :expiration-secs ttl-secs, :extend-on-read? extend-on-read?})))

(enc/def-print-impl [x CarmineSessionStore] (str "#" x))
(alter-meta! #'->CarmineSessionStore assoc :no-doc true)

(def ^:private opt-eid :carmine.ring/invalid-opts)
(def ^:private opts-what "`carmine-store` options")

(defn carmine-store
  "Returns a Ring session store (`ring.middleware.session.store/SessionStore`)
  backed by Redis:
    (wrap-session handler {:store (carmine-store mgr)})

  `conn-mgr` is a connection manager (see `taoensso.carmine-v4/conn-manager`),
  or a delay of one. Sentinel managers that prefer read replicas are
  unsupported.

  Options:
    `:key-prefix`      - Prefix for session keys (default \"carmine:session\").
    `:expiration-secs` - Seconds that a session persists after its last
                         write (default 30 days), or nil to persist forever.
    `:extend-on-read?` - When true, reads also reset the expiration (default
                         false). Needs Redis 6.2+.

  Session data is serialized with Nippy, using any Nippy options bound
  (with `with-freeze-opts`, `with-thaw-opts`) when Ring calls the store.

  Only keys that the store could have created are used, other cookie values
  are treated as no session. A write doesn't restore a session that was
  deleted or expired since it was read. Session data that can't be thawed is
  treated as no session."
  ([conn-mgr] (carmine-store conn-mgr nil))
  ([conn-mgr opts]
   (let [{:keys [key-prefix extend-on-read?]
          :or   {key-prefix "carmine:session", extend-on-read? false}}
         (when-not (nil? opts) (utils/have-opts! opt-eid opts-what
                      #{:key-prefix :expiration-secs :extend-on-read?} opts))

         expiration-secs (get opts :expiration-secs (enc/secs :days 30))]

     (when-not (delay? conn-mgr) (have-mgr conn-mgr))
     (utils/have-opt! opt-eid opts-what :key-prefix "a non-blank string"
       enc/nblank-str? key-prefix)
     (utils/have-opt! opt-eid opts-what :expiration-secs "nil or a positive integer"
       (utils/nil-or pos-int?) expiration-secs)
     (utils/have-opt! opt-eid opts-what :extend-on-read? "a boolean"
       boolean? extend-on-read?)

     (CarmineSessionStore. conn-mgr key-prefix (str key-prefix ":") expiration-secs extend-on-read?))))
