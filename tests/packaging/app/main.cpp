// A consumer of the installed (or fetched) siesta: it only has to compile,
// link and run.
#include <siesta/siesta.hpp>

#include <chrono>
#include <cstdio>

using namespace std::chrono_literals;

siesta::task<int> child(int x) {
    co_await siesta::sleep_for(1ms);
    co_return x * 2;
}

siesta::task<int> app() {
    auto group = co_await siesta::task_scope::here();
    int sum = 0;
    for (int i = 1; i <= 3; ++i)
        group.spawn([](int i, int& sum) -> siesta::task<void> { sum += co_await child(i); }(i, sum));
    co_await group.join();
    co_return sum == 12 ? 0 : 1;
}

int main() {
    int status = siesta::run(app());
    std::puts(status == 0 ? "consumer ok" : "consumer FAILED");
    return status;
}
