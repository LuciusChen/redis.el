;;; redis-test.el --- Tests for redis.el -*- lexical-binding: t; -*-

;; Copyright (C) 2026 Lucius Chen
;; SPDX-License-Identifier: GPL-3.0-or-later

;;; Code:

(require 'ert)
(require 'redis)

(ert-deftest redis-test-encode-command-uses-resp-bulk-strings ()
  "Command encoding should produce RESP2 bulk-array bytes."
  (should (equal (redis-encode-command "SET" "name" "lucius")
                 "*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$6\r\nlucius\r\n")))

(ert-deftest redis-test-encode-command-counts-utf-8-bytes ()
  "Command encoding should count bytes, not characters."
  (should (equal (redis-encode-command "SET" "city" "上海")
                 (encode-coding-string
                  "*3\r\n$3\r\nSET\r\n$4\r\ncity\r\n$6\r\n上海\r\n"
                  'utf-8 t))))

(defmacro redis-test--with-pipe-conn (var &rest body)
  "Run BODY with VAR bound to a `redis-conn' over a fresh unibyte pipe.
The process and its buffer are cleaned up even when an assertion fails,
so a red test cannot leak them."
  (declare (indent 1) (debug (symbolp body)))
  (let ((buf (make-symbol "buffer"))
        (proc (make-symbol "process")))
    `(let* ((,buf (generate-new-buffer " *redis-test-conn*"))
            (,proc (progn
                     (with-current-buffer ,buf
                       (set-buffer-multibyte nil))
                     (make-pipe-process :name "redis-test-conn"
                                        :buffer ,buf
                                        :coding 'binary
                                        :noquery t)))
            (,var (make-redis-conn :process ,proc)))
       (unwind-protect
           (progn ,@body)
         (when (process-live-p ,proc)
           (delete-process ,proc))
         (when (buffer-live-p ,buf)
           (kill-buffer ,buf))))))

(defun redis-test--insert (conn bytes)
  "Append raw BYTES to CONN's process buffer."
  (with-current-buffer (process-buffer (redis-conn-process conn))
    (goto-char (point-max))
    (insert bytes)))

(defun redis-test--read (bytes)
  "Return what `redis--read-response' reads once the server sent BYTES."
  (redis-test--with-pipe-conn conn
    (redis-test--insert conn bytes)
    (redis--read-response conn)))

(defun redis-test--scan (bytes)
  "Scan raw BYTES in a fresh unibyte buffer and return the scan result."
  (with-temp-buffer
    (set-buffer-multibyte nil)
    (insert bytes)
    (redis--scan-available (redis--make-scan-state :pos (point-min)))))

(defun redis-test--command-with-reply (conn reply command &rest arguments)
  "Run `redis-command' for COMMAND and ARGUMENTS with canned server REPLY."
  (redis-test--insert conn reply)
  (cl-letf (((symbol-function 'process-send-string) #'ignore))
    (apply #'redis-command conn command arguments)))

(defmacro redis-test--with-mock-network (var &rest body)
  "Run BODY with `make-network-process' returning a pipe process.
VAR is bound to a plist updated with :args, :buffer, and :process from
the latest `make-network-process' call.  Any pipe or buffer left live
when BODY exits is cleaned up."
  (declare (indent 1) (debug (symbolp body)))
  (let ((created (make-symbol "created"))
        (pair (make-symbol "pair")))
    `(let (,var ,created)
       (unwind-protect
           (cl-letf (((symbol-function 'make-network-process)
                      (lambda (&rest args)
                        (let* ((buffer (plist-get args :buffer))
                               (process (make-pipe-process
                                         :name "redis-test-connect"
                                         :buffer buffer
                                         :coding 'binary
                                         :noquery t)))
                          (push (cons process buffer) ,created)
                          (setq ,var (list :args args
                                           :buffer buffer
                                           :process process))
                          process))))
             ,@body)
         (dolist (,pair ,created)
           (when (process-live-p (car ,pair))
             (delete-process (car ,pair)))
           (when (buffer-live-p (cdr ,pair))
             (kill-buffer (cdr ,pair))))))))

(ert-deftest redis-test-read-basic-response-types ()
  "Reading should decode simple, integer, bulk, null, and array values."
  (pcase-dolist (`(,bytes ,expected)
                 `(("+OK\r\n" "OK")
                   (,(encode-coding-string "+上海\r\n" 'utf-8 t) "上海")
                   (":42\r\n" 42)
                   ("$5\r\nhello\r\n" "hello")
                   ("$0\r\n\r\n" "")
                   ("$-1\r\n" nil)
                   ("*-1\r\n" nil)
                   ("*0\r\n" nil)
                   ("*2\r\n$3\r\nfoo\r\n:7\r\n" ("foo" 7))
                   ("*2\r\n*1\r\n+a\r\n$1\r\nb\r\n" (("a") "b"))))
    (ert-info ((format "%S" bytes))
      (should (equal (redis-test--read bytes) expected)))))

(ert-deftest redis-test-error-response-signals-redis-error ()
  "RESP error replies, nested ones included, should not be ordinary values."
  (pcase-dolist (`(,bytes ,message)
                 `(("-WRONGTYPE bad type\r\n" "WRONGTYPE bad type")
                   (,(encode-coding-string "-ERR 上海\r\n" 'utf-8 t) "ERR 上海")
                   ("*2\r\n+OK\r\n-ERR nested\r\n" "ERR nested")))
    (ert-info ((format "%S" bytes))
      (let ((err (should-error (redis-test--read bytes) :type 'redis-error)))
        (should (eq (car err) 'redis-error))
        (should (equal (cadr err) message))))))

(ert-deftest redis-test-read-response-consumes-error-before-signaling ()
  "Connection reads should advance past Redis error replies."
  (redis-test--with-pipe-conn conn
    (redis-test--insert conn "-ERR bad\r\n+OK\r\n")
    (should-error (redis--read-response conn) :type 'redis-error)
    (should (equal (redis--read-response conn) "OK"))
    (with-current-buffer (process-buffer (redis-conn-process conn))
      (should (= (buffer-size) 0)))))

(ert-deftest redis-test-scan-waits-for-incomplete-responses ()
  "Scanning should report no response until all of its bytes arrived."
  (dolist (bytes '("$5\r\nhel" "$5\r\nhello\r" "*2\r\n:1\r\n" "+OK\r"))
    (ert-info ((format "%S" bytes))
      (should-not (redis-test--scan bytes)))))

(ert-deftest redis-test-malformed-numbers-signal-protocol-error ()
  "RESP integers and lengths should use strict decimal syntax."
  (dolist (bytes '(":wat\r\n" "$wat\r\n\r\n" "*wat\r\n"))
    (ert-info ((format "%S" bytes))
      (should-error (redis-test--read bytes) :type 'redis-protocol-error))))

(ert-deftest redis-test-abandoned-exchange-invalidates-connection ()
  "Timeouts, quits, and throws mid-exchange must discard the stream.
After a command is sent the reply's framing is ambiguous to the next
caller, so every abandonment closes the connection; `while-no-input'
throws rather than signals, which escapes handlers that only cover
errors and quit."
  (dolist (exit '(timeout quit throw))
    (ert-info ((format "exit: %s" exit))
      (redis-test--with-pipe-conn conn
        (cl-letf (((symbol-function 'process-send-string) #'ignore)
                  ((symbol-function 'redis--read-response)
                   (pcase exit
                     ;; The real read runs the timeout out against an
                     ;; empty pipe.
                     ('timeout (symbol-function 'redis--read-response))
                     ('quit (lambda (_conn) (signal 'quit nil)))
                     ('throw (lambda (_conn)
                               (throw 'redis-test-tag 'interrupted)))))
                  ((symbol-value 'redis-response-timeout)
                   (if (eq exit 'timeout) 0 redis-response-timeout)))
          (pcase exit
            ('timeout
             (should-error (redis-command conn "PING")
                           :type 'redis-timeout-error))
            ('quit
             (let (caught)
               (condition-case nil
                   (redis-command conn "PING")
                 (quit (setq caught t)))
               (should caught)))
            ('throw
             (should (eq (catch 'redis-test-tag
                           (redis-command conn "PING"))
                         'interrupted)))))
        (should (redis-conn-closed conn))
        (should-not (redis-live-p conn))
        (should-not (buffer-live-p (process-buffer (redis-conn-process conn))))))))

(ert-deftest redis-test-protocol-error-invalidates-connection ()
  "A malformed server response should close the connection."
  (redis-test--with-pipe-conn conn
    (should-error (redis-test--command-with-reply conn "?bad\r\n" "PING")
                  :type 'redis-protocol-error)
    (should (redis-conn-closed conn))
    (should-not (buffer-live-p (process-buffer (redis-conn-process conn))))))

(ert-deftest redis-test-server-error-keeps-connection-live ()
  "A consumed Redis error reply should not invalidate the connection."
  (redis-test--with-pipe-conn conn
    (should-error (redis-test--command-with-reply conn "-ERR bad\r\n" "PING")
                  :type 'redis-error)
    (should (redis-live-p conn))
    (should-not (redis-conn-closed conn))))

(ert-deftest redis-test-select-records-the-database-it-switches-to ()
  "A SELECT the server accepts should make its argument CONN's database.
CONN kept the database it was opened with, so a caller reading it went on
showing that database after a SELECT moved the connection.  A refused
SELECT, or one that MULTI only queues, leaves it."
  (pcase-dolist (`(,reply ,database)
                 '(("+OK\r\n" "1")
                   ("-ERR DB index is out of range\r\n" 0)
                   ("+QUEUED\r\n" 0)))
    (ert-info (reply)
      (redis-test--with-pipe-conn conn
        (setf (redis-conn-database conn) 0)
        (ignore-error redis-error
          (redis-test--command-with-reply conn reply "select" "1"))
        (should (equal (redis-conn-database conn) database))))))

(ert-deftest redis-test-local-encoding-error-keeps-connection-live ()
  "Invalid local command arguments should not invalidate the connection."
  (redis-test--with-pipe-conn conn
    (should-error (redis-command conn "SET" '(unsupported))
                  :type 'redis-protocol-error)
    (should (redis-live-p conn))
    (should-not (redis-conn-closed conn))))

(ert-deftest redis-test-fragmented-response-scans-incrementally ()
  "Fragmented input should resume from the last complete RESP token."
  (redis-test--with-pipe-conn conn
    (let ((chunks (list "bar\r\n"))
          scan-states)
      (redis-test--insert conn "*2\r\n$3\r\nfoo\r\n$3\r\n")
      (let ((original-scan (symbol-function 'redis--scan-available)))
        (cl-letf (((symbol-function 'redis--scan-available)
                   (lambda (state)
                     (push state scan-states)
                     (funcall original-scan state)))
                  ((symbol-function 'accept-process-output)
                   (lambda (&rest _)
                     (redis-test--insert conn (pop chunks))
                     t)))
          (should (equal (redis--read-response conn) '("foo" "bar")))))
      (should-not chunks)
      (should (> (length scan-states) 1))
      (let ((state (car scan-states)))
        (dolist (seen scan-states)
          (should (eq seen state))))
      (with-current-buffer (process-buffer (redis-conn-process conn))
        (should (= (buffer-size) 0))))))

(ert-deftest redis-test-incremental-line-scan-resumes-near-tail ()
  "Incomplete RESP lines should not be rescanned from their prefix."
  (with-temp-buffer
    (set-buffer-multibyte nil)
    (insert "+partial")
    (let ((state (redis--make-scan-state :pos (point-min))))
      (should-not (redis--scan-available state))
      (should (> (redis--scan-state-line-search state) (point-min)))
      (goto-char (point-max))
      (insert " response\r\n")
      (should (= (redis--scan-available state) (point-max))))))

(ert-deftest redis-test-command-blocks-input-throws ()
  "Command exchange must run with `throw-on-input' disabled.
Completion frameworks wrap candidate lookups in `while-no-input', which would
otherwise abandon a reply mid-flight on every keystroke."
  (redis-test--with-pipe-conn conn
    (let (observed)
      (cl-letf (((symbol-function 'process-send-string) #'ignore)
                ((symbol-function 'redis--read-response)
                 (lambda (_conn)
                   (setq observed throw-on-input)
                   "PONG")))
        (let ((throw-on-input 'outer-tag))
          (should (equal (redis-command conn "PING") "PONG")))
        (should-not observed)))))

(ert-deftest redis-test-response-resource-limits ()
  "RESP byte, bulk, element, and nesting limits should fail closed."
  (let ((redis-max-response-bytes 4))
    (should-error (redis-test--read "+OK\r\n") :type 'redis-protocol-error))
  (let ((redis-max-bulk-bytes 2))
    (should-error (redis-test--read "$3\r\nfoo\r\n")
                  :type 'redis-protocol-error))
  (let ((redis-max-elements 1))
    (should-error (redis-test--read "*2\r\n:1\r\n:2\r\n")
                  :type 'redis-protocol-error))
  (let ((redis-max-depth 1))
    (dolist (bytes '("*1\r\n*1\r\n+OK\r\n" "*1\r\n*0\r\n"))
      (ert-info ((format "%S" bytes))
        (should-error (redis-test--read bytes) :type 'redis-protocol-error))))
  (should (= (redis-test--read ":9223372036854775807\r\n")
             9223372036854775807))
  (should (= (redis-test--read ":-9223372036854775808\r\n")
             -9223372036854775808))
  (dolist (bytes '(":9223372036854775808\r\n"
                   ":-9223372036854775809\r\n"
                   ":000000000000000000001\r\n"
                   "$000000000000000000001\r\nx\r\n"))
    (ert-info ((format "%S" bytes))
      (should-error (redis-test--read bytes) :type 'redis-protocol-error))))

(ert-deftest redis-test-connect-is-bounded-and-cleans-up ()
  "Connection setup should be asynchronous, bounded, and leak-free."
  (redis-test--with-mock-network net
    (cl-letf (((symbol-function 'redis--wait-for-connect)
               (lambda (_process)
                 (signal 'redis-connection-error '("connect timeout")))))
      (should-error (redis-connect '(:host "db" :port 6379))
                    :type 'redis-connection-error))
    (should (plist-get (plist-get net :args) :nowait))
    (should-not (process-live-p (plist-get net :process)))
    (should-not (buffer-live-p (plist-get net :buffer)))))

(ert-deftest redis-test-connect-wait-dispatches-global-process-events ()
  "Asynchronous connect waits should not restrict event dispatch to the socket."
  (let ((status 'connect)
        accepted-process)
    (cl-letf (((symbol-function 'process-status) (lambda (_process) status))
              ((symbol-function 'redis--process-live-p)
               (lambda (_process) (eq status 'open)))
              ((symbol-function 'accept-process-output)
               (lambda (process &rest _)
                 (setq accepted-process process
                       status 'open)
                 t)))
      (redis--wait-for-connect :process))
    (should-not accepted-process)))

(ert-deftest redis-test-connect-quit-cleans-up ()
  "Quitting during connection setup should not leak transport resources."
  (redis-test--with-mock-network net
    (let (quit-seen)
      (cl-letf (((symbol-function 'redis--maybe-authenticate)
                 (lambda (&rest _args) (signal 'quit nil))))
        (condition-case nil
            (redis-connect '(:host "db" :port 6379))
          (quit (setq quit-seen t))))
      (should quit-seen)
      (should-not (process-live-p (plist-get net :process)))
      (should-not (buffer-live-p (plist-get net :buffer))))))

(ert-deftest redis-test-process-sentinel-does-not-pollute-wire-buffer ()
  "A remote close should stay transport state, not become RESP payload."
  (redis-test--with-pipe-conn conn
    (let* ((process (redis-conn-process conn))
           (buffer (process-buffer process)))
      (set-process-sentinel process #'redis--process-sentinel)
      (delete-process process)
      (accept-process-output nil 0.01)
      (with-current-buffer buffer
        (should (= (buffer-size) 0)))
      (should (process-get process 'redis-error))
      (should-error (redis--read-response conn)
                    :type 'redis-connection-error))))

(ert-deftest redis-test-connect-authenticates-and-selects-database ()
  "Connection setup should issue AUTH before SELECT."
  (redis-test--with-mock-network net
    (let (calls installed-sentinels)
      (cl-letf (((symbol-function 'redis-command)
                 (lambda (redis-connection command &rest arguments)
                   (push (process-sentinel
                          (redis-conn-process redis-connection))
                         installed-sentinels)
                   (push (cons command arguments) calls)
                   "OK")))
        (redis-connect '(:host "db" :port 6379
                         :user "app" :password "secret"
                         :database 2)))
      (should-not (plist-member (plist-get net :args) :sentinel))
      (should (equal installed-sentinels
                     '(redis--process-sentinel redis--process-sentinel)))
      (should (equal (nreverse calls)
                     '(("AUTH" "app" "secret") ("SELECT" 2)))))))

(ert-deftest redis-test-connect-names-buffer-and-process-without-collision ()
  "Connection setup should create a unibyte buffer and distinct process name."
  (redis-test--with-mock-network net
    (redis-connect '(:host "db" :port 6379))
    (let ((buf1 (plist-get net :buffer)))
      (should (equal (buffer-name buf1) " *redis db:6379*"))
      (should-not (buffer-local-value 'enable-multibyte-characters buf1))
      (should (equal (plist-get (plist-get net :args) :name) "redis db:6379"))
      (redis-connect '(:host "db" :port 6379))
      (let ((buf2 (plist-get net :buffer)))
        (should-not (eq buf2 buf1))
        (should (string-prefix-p " *redis db:6379*" (buffer-name buf2)))
        (should-not (equal (buffer-name buf2) (buffer-name buf1)))
        (should (equal (plist-get (plist-get net :args) :name)
                       "redis db:6379"))))))

(ert-deftest redis-test-large-array-preserves-order-and-incomplete-state ()
  "Large replies should preserve every element and wait for a missing byte."
  (let* ((values (number-sequence 0 9999))
         (bytes (concat "*10000\r\n"
                        (mapconcat (lambda (n) (format ":%d\r\n" n))
                                   values ""))))
    (should-not (redis-test--scan (substring bytes 0 -1)))
    (should (equal (redis-test--read bytes) values))))

(ert-deftest redis-test-live-basic-commands ()
  "Basic command path should work against a live Redis server."
  :tags '(:redis-live)
  (skip-unless (equal (getenv "REDIS_TEST_LIVE") "1"))
  (let* ((host (or (getenv "REDIS_TEST_HOST") "127.0.0.1"))
         (port (string-to-number (or (getenv "REDIS_TEST_PORT") "6379")))
         (prefix (make-temp-name "redis-el:"))
         (string-key (concat prefix ":string"))
         (hash-key (concat prefix ":hash"))
         (conn (redis-connect (list :host host :port port))))
    (unwind-protect
        (progn
          (should (redis-live-p conn))
          (should (equal (redis-command conn "PING") "PONG"))
          (should (equal
                   (redis-command conn "EVAL"
                                  "local a={} for i=1,10000 do a[i]=i end return a"
                                  0)
                   (number-sequence 1 10000)))
          (should (equal (redis-command conn "SET" string-key "hello") "OK"))
          (should (equal (redis-decode-string
                          (redis-command conn "GET" string-key))
                         "hello"))
          (should (= (redis-command conn "HSET" hash-key "field" "value") 1))
          (should (equal (mapcar #'redis-decode-string
                                 (redis-command conn "HGETALL" hash-key))
                         '("field" "value")))
          (should (consp (redis-command conn "SCAN" 0 "MATCH" (concat prefix ":*")))))
      (unwind-protect
          (redis-command conn "DEL" string-key hash-key)
        (redis-disconnect conn)))))

(provide 'redis-test)
;;; redis-test.el ends here
