// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
//
// One admin RPC per line of stdin, over the fd a server was given as `--admin-fd`, for tests
// that drive several workerd processes (`dynamic-handoff-test.py`). One connection serves every
// command: `add <name> <source>`, `do <class> <uniqueKey> <name> <source>`, `remove <name>`,
// `stats`, `repoint <worker> <binding> <targetService> <address>`,
// `move <service> <share> <address> [heat]`,
// `svcbind <name> <source> <binding> <targetService> <address> [entrypoint] [propsJson]`,
// `dobind <name> <source> <binding> <targetService> <class> <address>`,
// `dopair <name> <source> <localClass> <uniqueKey> <binding> <targetService> <targetClass>
// <address>`, `bg move <service> <share> <address> [heat]`, `quit`. `bg move` sends without
// waiting, answers `started`, and prints its answer as a later line prefixed `bg `.
#include <workerd/server/workerd-admin.capnp.h>
#include <workerd/server/workerd.capnp.h>

#include <capnp/rpc-twoparty.h>
#include <kj/async-io.h>

#include <poll.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

namespace admin = workerd::server::admin;
namespace config = workerd::server::config;

static std::string readFile(const std::string& path) {
  std::ifstream file(path);
  std::stringstream text;
  text << file.rdbuf();
  return text.str();
}

struct BackgroundErrors final: kj::TaskSet::ErrorHandler {
  void taskFailed(kj::Exception&& e) override {
    fprintf(stderr, "background admin command failed: %s\n", e.getDescription().cStr());
    fflush(stderr);
  }
};

static kj::String moveActorsAnswer(admin::MoveActorsResult::Reader result) {
  switch (result.which()) {
    case admin::MoveActorsResult::Which::MOVED:
      return kj::str("moved ", result.getMoved());
    case admin::MoveActorsResult::Which::NOT_FOUND:
      return kj::str("notFound");
    case admin::MoveActorsResult::Which::UNAVAILABLE:
      return kj::str("unavailable");
    case admin::MoveActorsResult::Which::ERROR:
      return kj::str("error: ", result.getError().cStr());
  }
  KJ_FAIL_REQUIRE("unknown MoveActorsResult");
}

int main(int argc, char** argv) {
  if (argc != 2) {
    fprintf(stderr, "usage: %s <admin-fd>\n", argv[0]);
    return 2;
  }
  auto io = kj::setupAsyncIo();
  auto stream = io.lowLevelProvider->wrapSocketFd(atoi(argv[1]));
  capnp::TwoPartyClient rpc(*stream);
  auto client = rpc.bootstrap().castAs<admin::WorkerdAdmin>();
  BackgroundErrors backgroundErrors;
  kj::TaskSet tasks(backgroundErrors);
  std::string pending;
  bool eof = false;
  for (;;) {
    size_t newline;
    while ((newline = pending.find('\n')) != std::string::npos) {
      std::string line = pending.substr(0, newline);
      pending.erase(0, newline + 1);
      std::istringstream words(line);
      std::string op, name, source, className, uniqueKey;
      words >> op;
      if (op == "quit") return 0;
      if (op == "bg") {
        std::string cmd;
        words >> cmd;
        if (cmd != "move") {
          fprintf(stderr, "usage: bg move <service> <share> <address> [heat]\n");
          return 2;
        }
        std::string service, address, mode;
        double share = 0;
        words >> service >> share >> address;
        auto request = client.moveActorsRequest();
        request.setServiceName(service.c_str());
        request.setShare(static_cast<float>(share));
        request.setAddress(address.c_str());
        if (words >> mode) {
          request.setByHeat(mode == "heat");
        }
        auto promise = request.send().dropPipeline();
        tasks.add(promise.then(
            [](capnp::Response<admin::WorkerdAdmin::MoveActorsResults>&& reply) {
          auto answer = moveActorsAnswer(reply.getResult());
          printf("bg %s\n", answer.cStr());
          fflush(stdout);
        }));
        printf("started\n");
        fflush(stdout);
        continue;
      }
    if (op == "stats") {
      auto reply = client.statsRequest().send().wait(io.waitScope);
      printf("stats %u\n", reply.getWorkerServiceCount());
    } else if (op == "repoint") {
      std::string binding, targetService, address;
      words >> name >> binding >> targetService >> address;
      auto request = client.repointBindingRequest();
      request.setServiceName(name.c_str());
      request.setBindingName(binding.c_str());
      request.setTargetService(targetService.c_str());
      request.setAddress(address.c_str());
      auto reply = request.send().wait(io.waitScope);
      auto result = reply.getResult();
      switch (result.which()) {
        case admin::RepointBindingResult::Which::OK:
          printf("repointed\n");
          break;
        case admin::RepointBindingResult::Which::NOT_FOUND:
          printf("notFound\n");
          break;
        case admin::RepointBindingResult::Which::NOT_REMOTE:
          printf("notRemote\n");
          break;
        case admin::RepointBindingResult::Which::ERROR:
          printf("error: %s\n", result.getError().cStr());
          break;
      }
    } else if (op == "move") {
      std::string service, address, mode;
      double share = 0;
      words >> service >> share >> address;
      auto request = client.moveActorsRequest();
      request.setServiceName(service.c_str());
      request.setShare(static_cast<float>(share));
      request.setAddress(address.c_str());
      if (words >> mode) {
        request.setByHeat(mode == "heat");
      }
      auto reply = request.send().wait(io.waitScope);
      printf("%s\n", moveActorsAnswer(reply.getResult()).cStr());
    } else if (op == "dopair") {
      // A Worker with a local Durable Object class bound as SELF and a remote namespace binding
      // to another service's class, for a pair of Workers that bind each other.
      std::string localClass, targetClass, bindingName, targetService, address;
      words >> name >> source >> localClass >> uniqueKey >> bindingName >> targetService >>
          targetClass >> address;
      auto text = readFile(source);
      capnp::MallocMessageBuilder message;
      auto worker = message.initRoot<config::Worker>();
      worker.setCompatibilityDate("2026-01-01");
      auto module = worker.initModules(1)[0];
      module.setName("worker.js");
      module.setEsModule(text.c_str());
      auto ns = worker.initDurableObjectNamespaces(1)[0];
      ns.setClassName(localClass.c_str());
      ns.setUniqueKey(uniqueKey.c_str());
      worker.initDurableObjectStorage().setLocalDisk("local");
      auto bindings = worker.initBindings(2);
      auto self = bindings[0];
      self.setName("SELF");
      self.initDurableObjectNamespace().setClassName(localClass.c_str());
      auto remote = bindings[1];
      remote.setName(bindingName.c_str());
      auto designator = remote.initDurableObjectNamespace();
      designator.setClassName(targetClass.c_str());
      designator.setServiceName(targetService.c_str());
      designator.setClusterAddress(address.c_str());
      auto request = client.addWorkerRequest();
      request.setServiceName(name.c_str());
      request.setDigest(kj::ArrayPtr<const kj::byte>(
          reinterpret_cast<const kj::byte*>(text.data()), kj::min(text.size(), size_t(32))));
      request.setWorker(worker.asReader());
      auto reply = request.send().wait(io.waitScope);
      auto result = reply.getResult();
      switch (result.which()) {
        case admin::AddWorkerResult::Which::ADDED:
          printf("added\n");
          break;
        case admin::AddWorkerResult::Which::ALREADY_LOADED:
          printf("alreadyLoaded\n");
          break;
        case admin::AddWorkerResult::Which::RESTART_REQUIRED:
          printf("restartRequired: %s\n", result.getRestartRequired().cStr());
          break;
        case admin::AddWorkerResult::Which::ERROR:
          printf("error: %s\n", result.getError().cStr());
          break;
      }
    } else if (op == "svcbind" || op == "dobind") {
      bool service = op == "svcbind";
      std::string bindingName, targetService, address, entrypoint, props;
      words >> name >> source >> bindingName >> targetService;
      if (service) {
        words >> address;
        if (words >> entrypoint) {
          if (words >> props) {}
        }
      } else {
        words >> className >> address;
      }
      auto text = readFile(source);
      capnp::MallocMessageBuilder message;
      auto worker = message.initRoot<config::Worker>();
      worker.setCompatibilityDate("2026-01-01");
      auto module = worker.initModules(1)[0];
      module.setName("worker.js");
      module.setEsModule(text.c_str());
      auto binding = worker.initBindings(1)[0];
      binding.setName(bindingName.c_str());
      if (service) {
        auto designator = binding.initService();
        designator.setName(targetService.c_str());
        if (address != "-") {
          designator.setClusterAddress(address.c_str());
        }
        if (!entrypoint.empty() && entrypoint != "-") {
          designator.setEntrypoint(entrypoint.c_str());
        }
        if (!props.empty()) {
          designator.initProps().setJson(props.c_str());
        }
      } else {
        auto designator = binding.initDurableObjectNamespace();
        designator.setClassName(className.c_str());
        designator.setServiceName(targetService.c_str());
        designator.setClusterAddress(address.c_str());
      }
      auto request = client.addWorkerRequest();
      request.setServiceName(name.c_str());
      request.setDigest(kj::ArrayPtr<const kj::byte>(
          reinterpret_cast<const kj::byte*>(text.data()), kj::min(text.size(), size_t(32))));
      request.setWorker(worker.asReader());
      auto reply = request.send().wait(io.waitScope);
      auto result = reply.getResult();
      switch (result.which()) {
        case admin::AddWorkerResult::Which::ADDED:
          printf("added\n");
          break;
        case admin::AddWorkerResult::Which::ALREADY_LOADED:
          printf("alreadyLoaded\n");
          break;
        case admin::AddWorkerResult::Which::RESTART_REQUIRED:
          printf("restartRequired: %s\n", result.getRestartRequired().cStr());
          break;
        case admin::AddWorkerResult::Which::ERROR:
          printf("error: %s\n", result.getError().cStr());
          break;
      }
    } else if (op == "remove") {
      words >> name;
      auto request = client.removeWorkerRequest();
      request.setServiceName(name.c_str());
      auto reply = request.send().wait(io.waitScope);
      auto result = reply.getResult();
      switch (result.which()) {
        case admin::RemoveWorkerResult::Which::REMOVED:
          printf("removed\n");
          break;
        case admin::RemoveWorkerResult::Which::NOT_FOUND:
          printf("notFound\n");
          break;
        case admin::RemoveWorkerResult::Which::RESTART_REQUIRED:
          printf("restartRequired: %s\n", result.getRestartRequired().cStr());
          break;
        case admin::RemoveWorkerResult::Which::ERROR:
          printf("error: %s\n", result.getError().cStr());
          break;
      }
    } else {
      // add <name> <source-file>, or do <class> <uniqueKey> <name> <source-file>.
      bool durable = op == "do";
      if (durable) words >> className >> uniqueKey;
      words >> name >> source;
      std::vector<std::string> flags;
      for (std::string flag; words >> flag;) {
        flags.push_back(flag);
      }
      auto text = readFile(source);
      capnp::MallocMessageBuilder message;
      auto worker = message.initRoot<config::Worker>();
      worker.setCompatibilityDate("2026-01-01");
      if (!flags.empty()) {
        auto list = worker.initCompatibilityFlags(flags.size());
        for (size_t i = 0; i < flags.size(); ++i) list.set(i, flags[i].c_str());
      }
      auto module = worker.initModules(1)[0];
      module.setName("worker.js");
      module.setEsModule(text.c_str());
      if (durable) {
        auto ns = worker.initDurableObjectNamespaces(1)[0];
        ns.setClassName(className.c_str());
        ns.setUniqueKey(uniqueKey.c_str());
        worker.initDurableObjectStorage().setLocalDisk("local");
        auto binding = worker.initBindings(1)[0];
        binding.setName("COUNTER");
        binding.initDurableObjectNamespace().setClassName(className.c_str());
      }
      auto request = client.addWorkerRequest();
      request.setServiceName(name.c_str());
      // At most 32 bytes: the head of the source stands in for a digest here.
      request.setDigest(kj::ArrayPtr<const kj::byte>(
          reinterpret_cast<const kj::byte*>(text.data()), kj::min(text.size(), size_t(32))));
      request.setWorker(worker.asReader());
      auto reply = request.send().wait(io.waitScope);
      auto result = reply.getResult();
      switch (result.which()) {
        case admin::AddWorkerResult::Which::ADDED:
          printf("added\n");
          break;
        case admin::AddWorkerResult::Which::ALREADY_LOADED:
          printf("alreadyLoaded\n");
          break;
        case admin::AddWorkerResult::Which::RESTART_REQUIRED:
          printf("restartRequired: %s\n", result.getRestartRequired().cStr());
          break;
        case admin::AddWorkerResult::Which::ERROR:
          printf("error: %s\n", result.getError().cStr());
          break;
      }
    }
    fflush(stdout);
    }
    if (eof) {
      if (tasks.isEmpty()) break;
    }
    io.waitScope.poll();
    if (!eof) {
      struct pollfd input = {0, POLLIN, 0};
      int ready = ::poll(&input, 1, tasks.isEmpty() ? -1 : 10);
      if (ready > 0 && (input.revents & (POLLIN | POLLHUP | POLLERR)) != 0) {
        char buffer[4096];
        ssize_t count = ::read(0, buffer, sizeof(buffer));
        if (count > 0) {
          pending.append(buffer, static_cast<size_t>(count));
        } else if (count == 0 || (errno != EINTR && errno != EAGAIN)) {
          eof = true;
        }
      }
    } else if (!tasks.isEmpty()) {
      usleep(1000);
    }
  }
  return 0;
}
