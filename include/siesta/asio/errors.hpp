#pragma once
// boost::system::error_code as an adapt<> error channel (used by the Asio
// backend and the Asio interop).

#include <siesta/errors.hpp>

#include <boost/system/error_code.hpp>
#include <boost/system/system_error.hpp>

#include <exception>

namespace siesta {

// Let adapt<> treat boost::system::error_code as an error channel.
template <>
struct error_traits<boost::system::error_code> {
    static bool failed(const boost::system::error_code& e) noexcept { return static_cast<bool>(e); }
    static std::exception_ptr to_exception(const boost::system::error_code& e) {
        return std::make_exception_ptr(boost::system::system_error(e));
    }
};

} // namespace siesta
