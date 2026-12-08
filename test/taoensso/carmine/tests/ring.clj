(ns taoensso.carmine.tests.ring
  (:require
   [clojure.test     :as test :refer [deftest testing is]]
   [taoensso.encore  :as enc]
   [taoensso.carmine :as car  :refer [wcar]]
   [taoensso.carmine.ring :as ring]
   [taoensso.carmine.tests.config :as config]
   [ring.middleware.session.store :as store]))

(comment
  (remove-ns      'taoensso.carmine.tests.ring)
  (test/run-tests 'taoensso.carmine.tests.ring))

(def conn-opts config/conn-opts)
(defmacro wcar* [& body] `(car/wcar conn-opts ~@body))

(def tkey (partial car/key :carmine :temp :test :ring))
(defn clear-tkeys! []
  (when-let [ks (seq (wcar* (car/keys (tkey :*))))]
    (wcar* (doseq [k ks] (car/del k)))))

(test/use-fixtures :once (fn [f] (clear-tkeys!) (f) (clear-tkeys!)))

(deftest session-store
  (let [prefix (tkey "sessions")
        s      (ring/carmine-store conn-opts {:key-prefix prefix, :extend-on-read? true})
        k      (store/write-session s nil {:user 1})]

    (testing "Store keys"
      [(is (re-matches (re-pattern (str "\\Q" prefix ":\\E[0-9a-f-]{36}")) k))
       (is (= (store/read-session s k) {:user 1}))
       (is (= (store/write-session s k {:user 2}) k) "Existing key is kept")
       (is (= (store/read-session s k) {:user 2}))
       (is (nil? (store/delete-session s k)))
       (is (nil? (store/read-session s k)))])

    (testing "Updates, and deleted sessions aren't restored by writes"
      (doseq [[s ttl?] [[s true] [(ring/carmine-store conn-opts {:key-prefix prefix, :expiration-secs nil}) false]]]
        (let [k (store/write-session s nil {:user 1})]
          [(is (= (store/write-session s k {:user 2}) k))
           (is (if ttl? (pos? (wcar* (car/ttl k))) (= (wcar* (car/ttl k)) -1)) "Update sets TTL")
           (is (= (store/read-session s k) {:user 2}))
           (do (store/delete-session s k) ; E.g. logout during a concurrent request
               (is (= (store/write-session s k {:user 2 :cart [1]}) k)))
           (is (nil? (store/read-session s k)))
           (is (zero? (wcar* (car/exists k))))])))

    (testing "Other keys are never touched"
      (let [other   (tkey "other")
            similar (str (tkey "other-sessions") ":" (enc/uuid-str))
            upper   (str prefix ":" (.toUpperCase (enc/uuid-str))) ; Same length, bad UUID
            foreign (str (tkey "sessionz") ":" (enc/uuid-str))     ; Same length, bad prefix
            seeded  [other similar upper foreign]]
        (wcar* (doseq [k seeded] (car/set k "app-data")))
        (doseq [bad (into seeded [(str prefix ":not-a-uuid") (str prefix ":" (enc/uuid-str) ":x")
                                  (.toUpperCase (str prefix ":" (enc/uuid-str))) nil 42])]
          (is (nil? (store/read-session s bad)) (str "Read: " (pr-str bad)))
          (let [new-k (store/write-session s bad {:user 3})]
            (is (and (not= new-k bad) (.startsWith ^String new-k (str prefix ":")))
              (str "Write gets a new key: " (pr-str bad)))
            (is (= (store/read-session s new-k) {:user 3})))
          (is (nil? (store/delete-session s bad))))
        [(is (= (wcar* (mapv car/get seeded)) (mapv (constantly "app-data") seeded))
           "Not overwritten or deleted")
         (is (= (wcar* (mapv car/ttl seeded)) (mapv (constantly -1) seeded))
           "No expiry was set by reads")]))))
