(ns taoensso.carmine.ring
  "Carmine-backed Ring session store."
  {:author "Peter Taoussanis"}
  (:require
   [ring.middleware.session]
   [taoensso.encore  :as enc]
   [taoensso.carmine :as car :refer [wcar]]))

(def ^:private uuid-pattern #"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")

(defn- session-key?
  "Returns true iff `k` has the form `<prefix>:<lowercase uuid>`, like keys
  created by a store with given key prefix. Session keys come from untrusted
  cookies, so the store never touches other Redis keys."
  [prefix k]
  (boolean
    (when (string? k)
      (let [prefix (str prefix ":")
            k      ^String k]
        (and
          (== (.length k) (+ (.length prefix) 36))
          (.startsWith k prefix)
          (re-matches uuid-pattern (subs k (.length prefix))))))))

(comment (session-key? "p" (str "p:" (enc/uuid-str))))

(defrecord CarmineSessionStore [conn-opts prefix ttl-secs extend-on-read?]
  ring.middleware.session.store/SessionStore
  (read-session [_ k]
    (when (session-key? prefix k)
      (last
        (wcar conn-opts :as-pipeline
          (when (and extend-on-read? ttl-secs)
            (car/expire k ttl-secs))
          (car/get k)))))

  (delete-session [_ k]
    (when (session-key? prefix k)
      (wcar conn-opts (car/del k)))
    nil)

  (write-session [_ k data]
    (if (session-key? prefix k)
      (do
        ;; Only update existing sessions, so a request that read a session
        ;; before it was deleted (e.g. on logout) or expired can't restore it
        (wcar conn-opts
          (if ttl-secs
            (car/set k data "XX" "EX" ttl-secs)
            (car/set k data "XX")))
        k)

      ;; New session, or other keys (read as no session)
      (let [k (str prefix ":" (enc/uuid-str))]
        (wcar conn-opts
          (if ttl-secs
            (car/setex k ttl-secs data)
            (car/set   k          data)))
        k))))

(defn carmine-store
  "Creates and returns a Carmine-backed Ring `SessionStore`.

  Options include:
    `:expiration-secs` - How long session data should persist after last
                         write. nil => persist forever.
    `:extend-on-read?` - If true, expiration will also be extended by
                         session reads.

  Only `<key-prefix>:<lowercase uuid>` keys are used. Other cookie values
  are treated as no session, and writes with them get a new session key.
  A write doesn't restore a session that was deleted or expired since it
  was read."
  [conn-opts & [{:keys [key-prefix expiration-secs extend-on-read?]
                 :or   {key-prefix      "carmine:session"
                        expiration-secs (enc/secs :days 30)
                        extend-on-read? false}}]]
  (->CarmineSessionStore conn-opts key-prefix expiration-secs extend-on-read?))

(enc/deprecated
  (defn ^:no-doc ^:deprecated make-carmine-store ; 1.x backwards compatiblity
    "Prefer `carmine-store`."
    [& [s1 s2 & sn :as args]]
    (if (instance? taoensso.carmine.connections.ConnectionPool s1)
      (carmine-store {:pool s1 :spec s2} (apply hash-map sn))
      (apply carmine-store args))))
