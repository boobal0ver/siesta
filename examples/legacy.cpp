// How to write a siesta adapter for an existing callback-based library.
//
// Three parts, typically in three places:
//   1. the contract  -- a logical interface (would live in siesta or a
//                       shared "contracts" package)
//   2. the adapter   -- implements the contract on top of a concrete library
//   3. user code     -- depends on the contract only
//
// None of the three mentions Asio: they keep working on any backend.

#include <siesta/siesta.hpp>

#include <chrono>
#include <functional>
#include <iostream>
#include <map>
#include <mutex>
#include <string>
#include <system_error>
#include <thread>

using namespace siesta;
using namespace std::chrono_literals;

// ---- 1. contract ------------------------------------------------------------

struct weather_service {
    virtual ~weather_service() = default;
    virtual task<double> temperature(std::string city) = 0;
};

// ---- some third-party library we don't control --------------------------------

namespace acme {
class weather_client {
    std::mutex mtx_;
    std::map<int, bool> cancelled_;
    int next_ = 0;

public:
    using callback = std::function<void(std::error_code, double)>;

    int get_temperature(const std::string& city, callback cb) {
        int id;
        {
            std::lock_guard lk(mtx_);
            id = next_++;
        }
        std::thread([this, id, city, cb] {
            std::this_thread::sleep_for(city == "Slowtown" ? 500ms : 10ms);
            {
                std::lock_guard lk(mtx_);
                if (cancelled_[id])
                    return; // acme drops cancelled requests silently
            }
            if (city == "Atlantis")
                cb(std::make_error_code(std::errc::host_unreachable), 0);
            else
                cb({}, 20.0 + static_cast<double>(city.size()));
        }).detach();
        return id;
    }

    void cancel(int id) {
        std::lock_guard lk(mtx_);
        cancelled_[id] = true;
    }
};
} // namespace acme

// ---- 2. adapter -------------------------------------------------------------

class acme_weather final : public weather_service {
    acme::weather_client client_;

public:
    task<double> temperature(std::string city) override {
        co_return co_await adapt<void(std::error_code, double)>([&](auto cb) {
            int id = client_.get_temperature(city, cb);
            return [this, id] { client_.cancel(id); }; // cancel hook
        });
    }
};

// ---- 3. user code -----------------------------------------------------------

task<void> report(weather_service& weather) {
    auto got_berlin_paris = co_await when_all(weather.temperature("Berlin"), weather.temperature("Paris"));
    auto& [berlin, paris] = got_berlin_paris; // bound apart from the co_await: GCC 15 bug
    std::cout << "Berlin " << berlin << ", Paris " << paris << "\n";

    try {
        co_await weather.temperature("Atlantis");
    } catch (const std::system_error& e) {
        std::cout << "Atlantis: " << e.what() << "\n";
    }

    try {
        co_await with_timeout(weather.temperature("Slowtown"), 50ms);
    } catch (const timeout_error&) {
        std::cout << "Slowtown: timed out (request cancelled in acme)\n";
    }
}

int main() {
    acme_weather weather;
    run(report(weather));
}
