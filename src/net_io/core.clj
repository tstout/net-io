(ns net-io.core
  (:require [net-io.frame :as frame]
            [net-io.tcp :as tcp])
  (:gen-class))

(def frame frame/frame)
(def length-prefixed-codec frame/length-prefixed-codec)
(def listen! tcp/listen!)
(def connect! tcp/connect!)
(def send! tcp/send!)
(def close! tcp/close!)
(def local-port tcp/local-port)

(defn -main [& _]
  (println "net-io is a TCP framing library; use the net-io.core Clojure API."))
