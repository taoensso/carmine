(ns taoensso.carmine-v4.tests.pushes
  "Carmine v4 RESP3 push tests: pushes are skipped without disturbing replies."
  (:require
   [clojure.test        :refer [deftest is]]
   [taoensso.carmine-v4          :as car  :refer [wcar with-replies]]
   [taoensso.carmine-v4.resp.common :as com]
   [taoensso.carmine-v4.resp     :as resp]
   [taoensso.carmine-v4.conns    :as conns]
   [taoensso.carmine-v4.cluster  :as cluster]
   [taoensso.carmine-v4.tests.test-support :as support]))

(def tk  "Test key" support/test-key)
(def mgr_ support/manager_)

(support/use-clean-redis-fixture!)

;;;; Pushes

(defn- with-skipped-push-count
  "Calls `(f)` and returns [<result> <number of top-level pushes skipped>]."
  [f]
  (let [n* (java.util.concurrent.atomic.AtomicLong. 0)
        next-frame! com/next-frame!
        result
        (with-redefs [com/next-frame! ; Called once per skipped push
                      (fn [state] (.incrementAndGet n*) (next-frame! state))]
          (f))]
    [result (.get n*)]))

(deftest _basic-ping-skips-pushes
  (let [in  (com/str->in ">2\r\n+invalidate\r\n*1\r\n+k\r\n+PONG\r\n")
        out (java.io.BufferedOutputStream. (java.io.ByteArrayOutputStream.))]
    (is (= (resp/basic-ping! in out) "PONG"))))

(deftest _pooled-validation-skips-pushes
  (when (>= (support/redis-major-version) 6)
    (let [key (tk (str "validation-push:" (java.util.UUID/randomUUID)))]
      (with-open [mgr
                  (conns/conn-manager-pooled
                    {:conn-opts
                     {:init
                      {:commands
                       [["HELLO" 3]
                        ["CLIENT" "TRACKING" "ON" "BCAST" "PREFIX" key]]}}
                     :pool-opts
                     {:max-total 1, :max-idle 1
                      :ready-check-after-idle-ms 0}})]
        (let [conn-id (wcar mgr (resp/rcmd "CLIENT" "ID"))
              _       (wcar mgr_ (resp/rcmd "SET" key "changed"))
              ;; `local-echo` sends nothing, so only borrow validation reads
              [echo n-skipped] (with-skipped-push-count #(wcar mgr (car/local-echo :x)))]
          [(is (= echo :x))
           (is (pos? n-skipped) "Borrow validation skipped an invalidation push")
           (is (= (wcar mgr (resp/rcmd "CLIENT" "ID")) conn-id)
             "Borrow validation skipped the push on the same connection")
           (is (= (wcar mgr (resp/rcmd "GET" key)) "changed"))])))))

(deftest _cluster-reads-skip-pushes
  (is (= (#'cluster/read-cluster-reply!
           com/read-opts-natural
           (com/input-state
             (com/str->in ">2\r\n+notice\r\n+payload\r\n+OK\r\n")))
        "OK")))

(deftest _live-push-interleaving
  (when (some true? (support/supported-resp3-options))
    (let [key      (tk (str "push:" (java.util.UUID/randomUUID)))
          results_ (volatile! nil)]
      (with-open [mgr
                  (conns/conn-manager-unpooled
                    {:conn-opts {:init {:resp3? true}
                                 :socket-opts {:read-timeout-ms 2000}}})]
        (car/with-car mgr
          (fn []
            (let [tracking
                  (with-replies
                    (resp/rcmd "CLIENT" "TRACKING" "ON"
                      "BCAST" "PREFIX" key))]

              ;; A different connection generates a push that Redis places
              ;; ahead of the tracking connection's next ordinary reply.
              (wcar mgr_ (resp/rcmd "SET" key "value"))

              (vreset! results_
                {:tracking tracking
                 :replies
                 (with-skipped-push-count
                   #(with-replies {:as-vec? true}
                      (resp/rcmd "PING")
                      (resp/rcmd "GET" key)
                      (resp/rcmd "ECHO" "tail")))
                 :tracking-off
                 (with-replies (resp/rcmd "CLIENT" "TRACKING" "OFF"))
                 :final-ping
                 (with-replies (resp/rcmd "PING"))}))))

        (let [{:keys [tracking replies tracking-off final-ping]} @results_]
          [(is (= tracking "OK"))
           (is (= replies [["PONG" "value" "tail"] 1])
             "One interleaved push is skipped without consuming or reordering replies")
           (is (= tracking-off "OK"))
           (is (= final-ping "PONG")
             "The connection remains correctly framed and usable")])))))
