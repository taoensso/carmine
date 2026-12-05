(ns taoensso.carmine-v4.tests.ring
  "Carmine v4 Ring session store tests."
  (:require
   [clojure.test        :refer [deftest testing is]]
   [ring.middleware.session       :as session]
   [ring.middleware.session.store :as store]
   [taoensso.encore     :as enc]
   [taoensso.truss      :refer [throws?]]
   [taoensso.carmine.ring :as ring3]
   [taoensso.carmine-v4 :as car :refer [wcar]]
   [taoensso.carmine-v4.ring :as ring]
   [taoensso.carmine-v4.tests.test-support :as support]))

(def tk   "Test key" support/test-key)
(def mgr_ support/manager_)
(def prefix (tk "session"))

(support/use-clean-redis-fixture!)

(defn- ttl [k] (wcar mgr_ (car/ttl k)))

(deftest _basics
  (let [s (ring/carmine-store mgr_ {:key-prefix prefix})
        k (store/write-session s nil {:user "Ada"})]
    [(is (re-matches (re-pattern (str "\\Q" prefix ":\\E[0-9a-f-]{36}")) k))
     (is (= (store/read-session s k) {:user "Ada"}))
     (is (<= (- (enc/secs :days 30) 5) (ttl k) (enc/secs :days 30)) "Default expiration")
     (is (= (store/write-session s k {:user "Grace"}) k))
     (is (= (store/read-session s k) {:user "Grace"}))
     (is (nil? (store/delete-session s k)))
     (is (nil? (store/read-session s k)))
     (is (nil? (store/read-session s nil)))]))

(deftest _untrusted-keys
  (let [s     (ring/carmine-store mgr_ {:key-prefix prefix})
        other (tk "other")
        uuid  "0f8fad5b-d9cb-469f-a165-70867728950e"]
    (wcar mgr_
      (car/set other {:user "Ada"})
      (car/set (str prefix ":" uuid "x") {:user "Ada"})
      (car/set (str prefix ":" (.toUpperCase ^String uuid)) {:user "Ada"}))

    [(testing "Keys not created by the store are never touched"
       (doseq [k [other "" (str prefix ":") (str prefix ":" uuid "x")
                  (str prefix ":" (.toUpperCase ^String uuid))
                  (str prefix ":" (enc/uuid-str) " ")
                  (str (tk "sessionx") ":" uuid) :kw 1]]
         [(is (nil? (store/read-session   s k)))
          (is (nil? (store/delete-session s k)))
          (is (= (store/write-session s k {:user "Mallory"}) k))])
       (is (= (wcar mgr_ (car/get other)) {:user "Ada"})))]))

(deftest _no-resurrection
  (let [s (ring/carmine-store mgr_ {:key-prefix prefix})
        k (store/write-session s nil {:user "Ada"})]
    (store/delete-session s k) ; E.g. logout during a concurrent request
    [(is (= (store/write-session s k {:user "Ada" :cart [1]}) k))
     (is (nil? (store/read-session s k)) "Deleted session isn't restored")
     (is (zero? (wcar mgr_ (car/exists k))))]))

(deftest _expiration
  [(testing "No expiration"
     (let [s (ring/carmine-store mgr_ {:key-prefix prefix, :expiration-secs nil})
           k (store/write-session s nil {:a 1})]
       (store/write-session s k {:a 2})
       [(is (= (ttl k) -1))
        (is (= (store/read-session s k) {:a 2}))]))

   (testing "Writes reset expiration"
     (let [s (ring/carmine-store mgr_ {:key-prefix prefix, :expiration-secs 100})
           k (store/write-session s nil {:a 1})]
       (wcar mgr_ (car/expire k 10))
       [(is (= (store/read-session s k) {:a 1}))
        (is (<= (ttl k) 10) "Reads don't reset expiration by default")
        (do (store/write-session s k {:a 2}) (is (> (ttl k) 50)))]))

   (when (>= (support/redis-major-version) 7) ; GETEX needs Redis 6.2+
     (testing "`:extend-on-read?`"
       (let [s (ring/carmine-store mgr_ {:key-prefix prefix, :expiration-secs 100, :extend-on-read? true})
             k (store/write-session s nil {:a 1})]
         (wcar mgr_ (car/expire k 10))
         [(is (= (store/read-session s k) {:a 1}))
          (is (> (ttl k) 50))])))])

(deftest _robustness
  (let [s (ring/carmine-store mgr_ {:key-prefix prefix})]
    [(testing "Unthawable session data is no session"
       (let [k (store/write-session s nil {:a 1})]
         (wcar mgr_ (car/set k (car/freeze {:a 1} {:password [:salted "secret"]})))
         (is (nil? (store/read-session s k)))))

     (testing "Ambient Nippy options are used"
       (let [k (car/with-freeze-opts {:password [:salted "secret"]}
                 (store/write-session s nil {:a 1}))]
         [(is (nil? (store/read-session s k)))
          (is (= (car/with-thaw-opts {:password [:salted "secret"]}
                   (store/read-session s k))
                {:a 1}))]))

     (testing "Ambient reply bindings are ignored"
       (let [k (store/write-session s nil {:a 1})]
         [(is (= (binding [car/*auto-thaw?* false] (store/read-session s k)) {:a 1}))
          (is (= (car/natural-replies (store/read-session s k)) {:a 1}))
          (is (= (car/as-bytes (store/read-session s k)) {:a 1}))]))

     (testing "Other errors throw"
       (let [k (store/write-session s nil {:a 1})]
         (wcar mgr_ (car/del k) (car/lpush k "x"))
         (is (throws? :ex-info {:eid :carmine/reply-errors} (store/read-session s k)))))]))

(deftest _options
  [(let [s (ring/carmine-store @mgr_ {:key-prefix prefix})]
     (is (= (store/read-session s (store/write-session s nil {:a 1})) {:a 1}) "Manager or delay"))
   (is (re-find #"CarmineSessionStore" (pr-str (ring/carmine-store mgr_))))
   (is (throws? :ex-info {:eid :carmine.ring/invalid-opts} (ring/carmine-store mgr_ false)))
   (is (throws? :ex-info {:eid :carmine.ring/invalid-opts} (ring/carmine-store mgr_ {:expiration-sec 10})))
   (is (throws? :ex-info {:eid :carmine.ring/invalid-opts} (ring/carmine-store mgr_ {:expiration-secs 0})))
   (is (throws? :ex-info {:eid :carmine.ring/invalid-opts} (ring/carmine-store mgr_ {:key-prefix ""})))
   (is (throws? :ex-info {:eid :carmine.ring/invalid-opts} (ring/carmine-store mgr_ {:extend-on-read? 1})))
   (is (throws? :ex-info {:eid :carmine.ring/invalid-manager} (ring/carmine-store {:pool {} :spec {}})))
   (is (throws? :ex-info {:eid :carmine.ring/invalid-manager}
         (store/read-session (ring/carmine-store (delay {}) {:key-prefix prefix})
           (str prefix ":" (enc/uuid-str)))))])

(deftest _ring-middleware
  (let [s       (ring/carmine-store mgr_ {:key-prefix prefix})
        handler (session/wrap-session
                  (fn [{:keys [session uri]}]
                    (case uri
                      "/login"  {:status 200, :session {:user "Ada"}}
                      "/whoami" {:status 200, :body (:user session)}
                      "/logout" {:status 200, :session nil}))
                  {:store s})

        cookie
        (fn [resp]
          (let [[c] (get-in resp [:headers "Set-Cookie"])]
            (second (re-find #"ring-session=([^;]+)" c))))

        req (fn [uri k] {:uri uri, :headers (if k {"cookie" (str "ring-session=" k)} {})})
        k   (cookie (handler (req "/login" nil)))]

    [(is (string? k))
     (is (= (:body (handler (req "/whoami" k))) "Ada"))
     (do (handler (req "/logout" k))
         (is (nil? (:body (handler (req "/whoami" k))))))

     (testing "Unknown or invalid cookies get a fresh session"
       (doseq [bad-k [k "bogus"]]
         (let [new-k (cookie (handler (req "/login" bad-k)))]
           [(is (not= new-k bad-k))
            (is (= (:body (handler (req "/whoami" new-k))) "Ada"))])))]))

(deftest _v3-interop
  (let [s3 (ring3/carmine-store support/v3-test-conn-opts {:key-prefix prefix})
        s4 (ring/carmine-store mgr_ {:key-prefix prefix})
        k3 (store/write-session s3 nil {:v 3})
        k4 (store/write-session s4 nil {:v 4})]
    [(is (= (store/read-session s4 k3) {:v 3}))
     (is (= (store/read-session s3 k4) {:v 4}))]))
