/**
 *    Copyright (C) 2025 EloqData Inc.
 *
 *    This program is free software: you can redistribute it and/or  modify
 *    it under either of the following two licenses:
 *    1. GNU Affero General Public License, version 3, as published by the Free
 *    Software Foundation.
 *    2. GNU General Public License as published by the Free Software
 *    Foundation; version 2 of the License.
 *
 *    This program is distributed in the hope that it will be useful,
 *    but WITHOUT ANY WARRANTY; without even the implied warranty of
 *    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *    GNU Affero General Public License or GNU General Public License for more
 *    details.
 *
 *    You should have received a copy of the GNU Affero General Public License
 *    and GNU General Public License V2 along with this program.  If not, see
 *    <http://www.gnu.org/licenses/>.
 *
 */
#pragma once

#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>

namespace txservice
{
/**
 * @brief One bit for each entry of a cc page, by the entry's position.
 *
 * The bits have to follow the entries: whoever inserts, removes or moves
 * entries of a page does the same here.
 */
class EntryBitmap
{
public:
    static constexpr size_t kCapacity = 64;

    bool Test(size_t pos) const
    {
        assert(pos < kCapacity);
        return (bits_ >> pos) & 1;
    }

    /** @return Whether any bit is set. */
    bool Any() const
    {
        return bits_ != 0;
    }

    void Set(size_t pos)
    {
        assert(pos < kCapacity);
        bits_ |= uint64_t{1} << pos;
    }

    void Clear(size_t pos)
    {
        assert(pos < kCapacity);
        bits_ &= ~(uint64_t{1} << pos);
    }

    /**
     * @brief Sets the bits of the first entries and clears the others.
     * @param count The number of entries.
     */
    void SetFirst(size_t count)
    {
        bits_ = Below(count);
    }

    /**
     * @brief Finds the first set bit.
     * @param from The position to start at.
     * @return The bit's position, or kCapacity without a set bit from there on.
     */
    size_t Next(size_t from) const
    {
        // Without a set bit the count of trailing zeros is 64.
        return std::countr_zero(bits_ & ~Below(from));
    }

    /**
     * @brief An entry is inserted. Those from its position on move up by one.
     * @param pos The new entry's position.
     * @param value The new entry's bit.
     */
    void Insert(size_t pos, bool value)
    {
        assert(pos < kCapacity && !Test(kCapacity - 1));
        const uint64_t below = Below(pos);
        bits_ = (bits_ & below) | ((bits_ & ~below) << 1) |
                (uint64_t{value} << pos);
    }

    /**
     * @brief An entry is removed. Those after it move down by one.
     * @param pos The removed entry's position.
     */
    void Remove(size_t pos)
    {
        assert(pos < kCapacity);
        const uint64_t below = Below(pos);
        bits_ = (bits_ & below) | ((bits_ >> 1) & ~below);
    }

    /**
     * @brief Takes away the entries from a position on.
     * @param pos The position of the first entry to take.
     * @return The bits of the taken entries, the first one at position 0.
     */
    EntryBitmap TakeFrom(size_t pos)
    {
        EntryBitmap taken;
        taken.bits_ = pos < kCapacity ? bits_ >> pos : 0;
        bits_ &= Below(pos);
        return taken;
    }

    /**
     * @brief Takes away the first entries. The others move down.
     * @param count The number of entries to take.
     * @return The bits of the taken entries.
     */
    EntryBitmap TakeFirst(size_t count)
    {
        const EntryBitmap rest = TakeFrom(count);
        const EntryBitmap taken = *this;
        *this = rest;
        return taken;
    }

    /**
     * @brief Entries are added behind the present ones.
     * @param added The bits of the added entries.
     * @param size The number of entries so far.
     */
    void Append(EntryBitmap added, size_t size)
    {
        bits_ |= size < kCapacity ? added.bits_ << size : 0;
    }

    /**
     * @brief Entries are added in front of the present ones.
     * @param added The bits of the added entries.
     * @param count The number of added entries.
     */
    void Prepend(EntryBitmap added, size_t count)
    {
        added.Append(*this, count);
        *this = added;
    }

private:
    /**
     * @param pos A position, at most kCapacity.
     * @return A mask of all positions below it.
     */
    static uint64_t Below(size_t pos)
    {
        return pos < kCapacity ? (uint64_t{1} << pos) - 1 : ~uint64_t{0};
    }

    uint64_t bits_{0};
};
}  // namespace txservice
